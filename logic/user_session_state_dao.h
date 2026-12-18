#pragma once

#include <functional>
#include <string>
#include <unordered_map>

#include "wf_mysql.h"

namespace zvcast {

class UserSessionStateDao {
   public:
    explicit UserSessionStateDao(std::string mysql_url)
        : mysql_url_(std::move(mysql_url)) {}

    using Done = std::function<void(bool ok, std::string err)>;
    using SeqDone = std::function<void(bool ok, int64_t read_seq, std::string err)>;
    using ReadMapDone = std::function<void(
        bool ok, std::unordered_map<std::string, int64_t> read_seqs, std::string err)>;

    void UpsertReadSeq(SeriesWork* cur, int64_t user_id,
                       const std::string& session_id, int64_t read_seq, Done cb);
    void GetReadSeq(SeriesWork* cur, int64_t user_id, const std::string& session_id,
                    SeqDone cb);
    // /api/sync 批量读该用户所有会话的已读游标（一次查询）。
    void ListReadSeqs(SeriesWork* cur, int64_t user_id, ReadMapDone cb);

   private:
    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
