#pragma once

#include <cstdint>
#include <functional>
#include <string>
#include <vector>

#include "series_push.h"
#include "workflow/MySQLResult.h"
#include "workflow/MySQLUtil.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

namespace zvcast {

struct MySQLQueryResult {
    bool success = false;
    bool has_result_set = false;
    unsigned long long affected_rows = 0;
    unsigned long long insert_id = 0;
    int rows_count = 0;
    int error_code = 0;    // MySQL 协议错误码（error packet）
    int task_state = 0;    // workflow 任务状态
    int task_error = 0;
    std::string error_msg;
    // rows 中的 MySQLCell 仅在 task 回调内有效，不可带出回调。
    std::vector<std::vector<protocol::MySQLCell>> rows;
};

using MySQLQueryCallback =
    std::function<void(WFMySQLTask*, const MySQLQueryResult&)>;

std::string PercentEncodeMysql(const std::string& s);
std::string BuildMysqlUrl(const std::string& host, int port,
                          const std::string& user, const std::string& password,
                          const std::string& db);

std::string SqlQuote(const std::string& s);  // 单引号 + escape，拼 SQL 字面量
std::string SqlInt(int64_t v);

int64_t CellI64(const protocol::MySQLCell& c);
std::string CellStr(const protocol::MySQLCell& c);

MySQLQueryResult collect_mysql_query_result(WFMySQLTask* task);
// 去掉 rows，只留计数/错误，便于放进事务结果（单元格指针不能出回调）。
MySQLQueryResult make_mysql_query_summary(const MySQLQueryResult& result);

WFMySQLTask* create_mysql_query_task(const std::string& mysql_url,
                                     const std::string& sql,
                                     MySQLQueryCallback callback);

void push_mysql_query(SeriesWork* current, const std::string& mysql_url,
                      const std::string& sql, MySQLQueryCallback callback);

}  // namespace zvcast
