#pragma once

#include <functional>
#include <string>
#include <vector>

#include "model.h"
#include "wf_mysql.h"

namespace zvcast {

// MySQL 持久预留的会话序号号段：(previous_high, reserved_high] 归本次调用独占。
// previous_high 是发号前已持久化的最高水位；Redis 状态丢失时从它之后续号。
struct SessionSeqLease {
    int64_t previous_high{0};
    int64_t reserved_high{0};
};

class SessionDao {
   public:
    explicit SessionDao(std::string mysql_url)
        : mysql_url_(std::move(mysql_url)) {}

    using SessionDone =
        std::function<void(bool ok, Session session, std::string err)>;
    using SessionListDone =
        std::function<void(bool ok, std::vector<Session> sessions, std::string err)>;
    using SeqLeaseDone = std::function<void(
        bool ok, SessionSeqLease lease, std::string err)>;

    void GetSessionById(SeriesWork* cur, const std::string& session_id,
                        SessionDone cb);
    void ListUserSingleSessions(SeriesWork* cur, int64_t user_id,
                                SessionListDone cb);

    // 在 MySQL 原子预租一段会话序号：INSERT IGNORE + CAS UPDATE 循环。
    // floor_hint 是 Redis 当前已发出的序号（升级/首次建行时用来保证新水位
    // 不低于它）；行不存在时还会合并 message 表已落盘的最大 msg_seq。
    void LeaseSessionSeq(SeriesWork* cur, const std::string& session_id,
                         int64_t batch, int64_t floor_hint, SeqLeaseDone cb);

   private:
    void FetchSession(SeriesWork* cur, const std::string& session_id,
                      SessionDone cb);

    std::string mysql_url_;  // workflow MySQL URL
};

}  // namespace zvcast
