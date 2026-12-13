#include "wf_mysql.h"

#include <cctype>
#include <cstdio>
#include <memory>
#include <utility>

#include "logging.h"

namespace zvcast {
namespace {

void mark_mysql_task_failed(WFMySQLTask* task, MySQLQueryResult& result) {
    result.task_state = task->get_state();
    result.task_error = task->get_error();
    if (task->get_state() != WFT_STATE_SUCCESS) {
        result.error_msg = "workflow mysql task failed";
    }
}

}  // namespace

std::string PercentEncodeMysql(const std::string& s) {
    std::string out;
    out.reserve(s.size() * 3);
    for (unsigned char c : s) {
        if (std::isalnum(c) || c == '-' || c == '_' || c == '.' || c == '~') {
            out.push_back(static_cast<char>(c));
        } else {
            char buf[8];
            std::snprintf(buf, sizeof(buf), "%%%02X", c);
            out += buf;
        }
    }
    return out;
}

std::string BuildMysqlUrl(const std::string& host, int port,
                          const std::string& user, const std::string& password,
                          const std::string& db) {
    return fmt::format("mysql://{}:{}@{}:{}/{}", PercentEncodeMysql(user),
                       PercentEncodeMysql(password),
                       host.empty() ? "127.0.0.1" : host,
                       port > 0 ? port : 3306, db);
}

std::string SqlQuote(const std::string& s) {
    return fmt::format("'{}'", protocol::MySQLUtil::escape_string(s));
}

std::string SqlInt(int64_t v) { return std::to_string(v); }

int64_t CellI64(const protocol::MySQLCell& c) {
    if (c.is_null()) return 0;
    if (c.is_ulonglong()) return static_cast<int64_t>(c.as_ulonglong());
    if (c.is_int()) return c.as_int();
    if (c.is_string()) {
        try {
            return std::stoll(c.as_string());
        } catch (...) {
            return 0;
        }
    }
    return 0;
}

std::string CellStr(const protocol::MySQLCell& c) {
    if (c.is_null()) return {};
    // as_string() 只认 CHAR/VARCHAR/DECIMAL/JSON；TEXT 列是 BLOB 类型，
    // 用它会拿到空串（message.content_json 就是 TEXT）。直接取原始字节。
    const void* data = nullptr;
    size_t len = 0;
    int type = 0;
    c.get_cell_nocopy(&data, &len, &type);
    return data ? std::string(static_cast<const char*>(data), len) : std::string();
}

MySQLQueryResult collect_mysql_query_result(WFMySQLTask* task) {
    MySQLQueryResult result;
    mark_mysql_task_failed(task, result);
    if (task->get_state() != WFT_STATE_SUCCESS) {
        return result;
    }

    protocol::MySQLResponse* resp = task->get_resp();
    // 三种包：error / OK（写语句） / result set（SELECT）。单元格只在本回调内有效。
    if (resp->is_error_packet()) {
        result.error_code = resp->get_error_code();
        result.error_msg = resp->get_error_msg();
        return result;
    }
    if (resp->is_ok_packet()) {
        result.success = true;
        result.affected_rows = resp->get_affected_rows();
        result.insert_id = resp->get_last_insert_id();
        return result;
    }

    protocol::MySQLResultCursor cursor(resp);
    if (cursor.get_cursor_status() != MYSQL_STATUS_GET_RESULT) {
        return result;
    }

    result.success = true;
    result.has_result_set = true;
    result.rows_count = cursor.get_rows_count();

    std::vector<protocol::MySQLCell> row;
    while (cursor.fetch_row(row)) {
        result.rows.push_back(std::move(row));
        row.clear();
    }
    return result;
}

MySQLQueryResult make_mysql_query_summary(const MySQLQueryResult& result) {
    MySQLQueryResult summary;
    summary.success = result.success;
    summary.has_result_set = result.has_result_set;
    summary.affected_rows = result.affected_rows;
    summary.insert_id = result.insert_id;
    summary.rows_count = result.rows_count;
    summary.error_code = result.error_code;
    summary.task_state = result.task_state;
    summary.task_error = result.task_error;
    summary.error_msg = result.error_msg;
    return summary;
}

WFMySQLTask* create_mysql_query_task(const std::string& mysql_url,
                                     const std::string& sql,
                                     MySQLQueryCallback callback) {
    // workflow 回调是 C 函数风格，把 std::function 放堆上带到回调里，回调结束再删。
    auto* cb = new MySQLQueryCallback(std::move(callback));
    WFMySQLTask* task = WFTaskFactory::create_mysql_task(
        mysql_url, 1, [cb](WFMySQLTask* t) {
            std::unique_ptr<MySQLQueryCallback> guard(cb);
            MySQLQueryResult result = collect_mysql_query_result(t);
            if (*guard) {
                (*guard)(t, result);
            }
        });
    task->get_req()->set_query(sql);
    return task;
}

void push_mysql_query(SeriesWork* current, const std::string& mysql_url,
                      const std::string& sql, MySQLQueryCallback callback) {
    // 必须接到调用方 series。空 series 禁止另开一条（会丢掉请求上下文）。
    WFMySQLTask* task =
        create_mysql_query_task(mysql_url, sql, std::move(callback));
    series_push(current, task);
}

}  // namespace zvcast
