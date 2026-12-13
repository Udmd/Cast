#include "mysql_txn.h"

#include <atomic>
#include <memory>
#include <utility>

#include "workflow/WFMySQLConnection.h"
#include "workflow/Workflow.h"

namespace zvcast {
namespace {

constexpr int kTxnConnectionIdBase = 10000;
std::atomic<int> g_next_txn_connection_id{0};

struct MySQLTransactionState {
    explicit MySQLTransactionState(const std::string& mysql_url,
                                   std::vector<MySQLTransactionStep> steps,
                                   MySQLTransactionCallback callback)
        : conn(kTxnConnectionIdBase + g_next_txn_connection_id.fetch_add(1)),
          steps(std::move(steps)),
          callback(std::move(callback)) {
        conn.init(mysql_url);
    }

    WFMySQLConnection conn;  // 独立连接，BEGIN/COMMIT 绑在同一会话
    std::vector<MySQLTransactionStep> steps;
    MySQLTransactionCallback callback;
    MySQLTransactionResult result;
    std::size_t next_step = 0;  // 下一步下标；等于 size 时走 COMMIT
    bool failed = false;
};

void finish_transaction(WFMySQLTask* task, MySQLTransactionState* raw_state) {
    std::unique_ptr<MySQLTransactionState> state(raw_state);
    if (state->callback) {
        state->callback(task, state->result);
    }
}

void push_disconnect(SubTask* current, MySQLTransactionState* state);
void push_rollback(SubTask* current, MySQLTransactionState* state);
void push_next_step(SubTask* current, MySQLTransactionState* state);

void mark_failed(MySQLTransactionState* state, const MySQLTransactionStep& step,
                 const MySQLQueryResult& result) {
    state->failed = true;
    state->result.failed_step = state->next_step;
    state->result.failed_step_name = step.name;
    state->result.error_code = result.error_code;
    state->result.task_state = result.task_state;
    state->result.task_error = result.task_error;
    state->result.error_msg = result.error_msg;
}

void push_disconnect(SubTask* current, MySQLTransactionState* state) {
    WFMySQLTask* disconnect = state->conn.create_disconnect_task(
        [state](WFMySQLTask* task) { finish_transaction(task, state); });
    series_of(current)->push_back(disconnect);
}

void push_rollback(SubTask* current, MySQLTransactionState* state) {
    WFMySQLTask* rollback =
        state->conn.create_query_task("ROLLBACK", [state](WFMySQLTask* task) {
            MySQLQueryResult result = collect_mysql_query_result(task);
            state->result.rolled_back = result.success;
            if (!result.success && state->result.error_msg.empty()) {
                state->result.error_code = result.error_code;
                state->result.task_state = result.task_state;
                state->result.task_error = result.task_error;
                state->result.error_msg = result.error_msg;
            }
            push_disconnect(task, state);
        });
    series_of(current)->push_back(rollback);
}

void push_commit(SubTask* current, MySQLTransactionState* state) {
    WFMySQLTask* commit =
        state->conn.create_query_task("COMMIT", [state](WFMySQLTask* task) {
            MySQLQueryResult result = collect_mysql_query_result(task);
            state->result.committed = result.success;
            state->result.success = result.success;
            if (!result.success) {
                state->result.error_code = result.error_code;
                state->result.task_state = result.task_state;
                state->result.task_error = result.task_error;
                state->result.error_msg = result.error_msg;
            }
            push_disconnect(task, state);
        });
    series_of(current)->push_back(commit);
}

void push_next_step(SubTask* current, MySQLTransactionState* state) {
    if (state->next_step >= state->steps.size()) {
        push_commit(current, state);
        return;
    }
    const std::size_t step_index = state->next_step;
    const MySQLTransactionStep& step = state->steps[step_index];
    WFMySQLTask* query = state->conn.create_query_task(
        step.sql, [state, step_index](WFMySQLTask* task) {
            const MySQLTransactionStep& step = state->steps[step_index];
            MySQLQueryResult result = collect_mysql_query_result(task);

            bool step_ok = result.success;
            std::string validate_error;
            if (step_ok && step.require_affected_rows &&
                result.affected_rows == 0) {
                step_ok = false;
                validate_error = "affected rows is zero";
            }
            if (step_ok && step.validate) {
                step_ok = step.validate(result, &validate_error);
            }
            state->result.step_results.push_back(
                make_mysql_query_summary(result));
            if (!step_ok) {
                MySQLQueryResult failed_result =
                    make_mysql_query_summary(result);
                if (failed_result.error_msg.empty()) {
                    failed_result.error_msg = validate_error.empty()
                                                  ? "transaction step failed"
                                                  : validate_error;
                }
                mark_failed(state, step, failed_result);
                push_rollback(task, state);
                return;
            }
            state->next_step = step_index + 1;
            push_next_step(task, state);
        });
    series_of(current)->push_back(query);
}

}  // namespace

void push_mysql_transaction(SeriesWork* current, const std::string& mysql_url,
                            std::vector<MySQLTransactionStep> steps,
                            MySQLTransactionCallback callback) {
    // 连接 id 自增，避免和连接池其它任务串会话。失败路径仍 DISCONNECT 再回调。
    auto* state = new MySQLTransactionState(mysql_url, std::move(steps),
                                            std::move(callback));
    WFMySQLTask* begin =
        state->conn.create_query_task("BEGIN", [state](WFMySQLTask* task) {
            MySQLQueryResult result = collect_mysql_query_result(task);
            if (!result.success) {
                state->failed = true;
                state->result.error_code = result.error_code;
                state->result.task_state = result.task_state;
                state->result.task_error = result.task_error;
                state->result.error_msg = result.error_msg;
                push_disconnect(task, state);
                return;
            }
            push_next_step(task, state);
        });
    series_push(current, begin);
}

}  // namespace zvcast
