#pragma once

#include <cstddef>
#include <functional>
#include <string>
#include <vector>

#include "wf_mysql.h"

namespace zvcast {

using MySQLStepValidate =
    std::function<bool(const MySQLQueryResult&, std::string*)>;

// 事务里的一步。validate 在 SQL 成功后跑；返回 false 则整段 ROLLBACK。
struct MySQLTransactionStep {
    std::string name;                      // 失败日志里用的步骤名
    std::string sql;
    bool require_affected_rows = false;    // true：affected_rows==0 视为失败
    MySQLStepValidate validate = {};       // 可选：检查结果集 / 业务约束
};

struct MySQLTransactionResult {
    bool success = false;          // COMMIT 成功才为 true
    bool committed = false;
    bool rolled_back = false;
    std::size_t failed_step = 0;   // 失败步下标（从 0 计）；BEGIN 失败时为 0
    std::string failed_step_name;
    int error_code = 0;            // MySQL 协议错误码
    int task_state = 0;            // workflow 任务状态
    int task_error = 0;
    std::string error_msg;
    std::vector<MySQLQueryResult> step_results;  // 每步摘要（不含 rows 单元格）
};

using MySQLTransactionCallback =
    std::function<void(WFMySQLTask*, const MySQLTransactionResult&)>;

// BEGIN → 逐步执行 → 全成功 COMMIT → DISCONNECT；任一步失败 ROLLBACK → DISCONNECT。
// 使用独立 WFMySQLConnection（自增 id），避免和连接池串会话。
// 在飞事务与普通查询共用 mysql_max_connections 槽。
void push_mysql_transaction(SeriesWork* current, const std::string& mysql_url,
                            std::vector<MySQLTransactionStep> steps,
                            MySQLTransactionCallback callback);

}  // namespace zvcast
