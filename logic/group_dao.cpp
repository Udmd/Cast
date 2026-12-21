#include "group_dao.h"

#include <utility>

#include "logging.h"
#include "sql/group_sql.h"
#include "sql/session_sql.h"

namespace zvcast {
namespace {

void FinishDone(GroupDao::Done cb, bool ok, const MySQLQueryResult& r) {
    if (!cb) return;
    cb(ok && r.success,
       (ok && r.success)
           ? std::string()
           : (r.error_msg.empty() ? std::string("mysql operation failed")
                                  : r.error_msg));
}

}  // namespace

void GroupDao::CreateGroupInfo(SeriesWork* cur, const std::string& name,
                               int64_t owner_id, IdDone cb) {
    if (mysql_url_.empty() || owner_id <= 0) {
        if (cb) cb(false, 0, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::InsertInfo(name, owner_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, 0,
                   r.error_msg.empty() ? "create group failed" : r.error_msg);
                return;
            }
            cb(true, static_cast<int64_t>(r.insert_id), {});
        });
}

void GroupDao::InsertMember(SeriesWork* cur, int64_t gid, int64_t user_id,
                            int role, int64_t join_seq, Done cb) {
    if (mysql_url_.empty() || gid <= 0 || user_id <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::group::InsertMember(gid, user_id, role, join_seq),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::InsertMembers(SeriesWork* cur, int64_t gid,
                             const std::vector<std::pair<int64_t, int>>& users,
                             int64_t join_seq, Done cb) {
    if (mysql_url_.empty() || gid <= 0 || users.empty()) {
        if (cb) cb(!users.empty(), "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::InsertMembers(gid, users, join_seq),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::GetGroupInfo(SeriesWork* cur, int64_t gid, InfoDone cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(false, false, GroupInfo{}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::SelectInfo(gid),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, false, GroupInfo{},
                   r.error_msg.empty() ? "query group failed" : r.error_msg);
                return;
            }
            if (r.rows.empty() || r.rows[0].size() < 5) {
                cb(true, false, GroupInfo{}, {});
                return;
            }
            const auto& row = r.rows[0];
            GroupInfo g;
            g.gid = CellI64(row[0]);
            g.name = CellStr(row[1]);
            g.owner_id = CellI64(row[2]);
            g.created_at = CellI64(row[3]);
            g.member_count = CellI64(row[4]);
            cb(true, true, g, {});
        });
}

void GroupDao::GetMember(SeriesWork* cur, int64_t gid, int64_t user_id,
                         MemberDone cb) {
    if (mysql_url_.empty() || gid <= 0 || user_id <= 0) {
        if (cb) cb(true, false, GroupMemberState{}, {});
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::SelectMember(gid, user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, false, GroupMemberState{},
                   r.error_msg.empty() ? "query group member failed"
                                       : r.error_msg);
                return;
            }
            if (r.rows.empty() || r.rows[0].size() < 2) {
                cb(true, false, GroupMemberState{}, {});
                return;
            }
            GroupMemberState m;
            m.role = static_cast<int>(CellI64(r.rows[0][0]));
            m.join_seq = CellI64(r.rows[0][1]);
            cb(true, true, m, {});
        });
}

void GroupDao::CountMembers(SeriesWork* cur, int64_t gid, CountDone cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(true, 0, {});
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::CountMembers(gid),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, 0,
                   r.error_msg.empty() ? "count members failed" : r.error_msg);
                return;
            }
            int64_t count = 0;
            if (!r.rows.empty() && !r.rows[0].empty()) {
                count = CellI64(r.rows[0][0]);
            }
            cb(true, count, {});
        });
}

void GroupDao::ListMemberIds(SeriesWork* cur, int64_t gid, IdsDone cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::SelectMemberIds(gid),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list group members failed"
                                       : r.error_msg);
                return;
            }
            std::vector<int64_t> ids;
            ids.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (!row.empty()) {
                    const int64_t uid = CellI64(row[0]);
                    if (uid > 0) ids.push_back(uid);
                }
            }
            cb(true, std::move(ids), {});
        });
}

void GroupDao::ListMembers(SeriesWork* cur, int64_t gid, int64_t cursor,
                           int limit, MemberListDone cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    if (limit <= 0) limit = 50;
    push_mysql_query(
        cur, mysql_url_, sql::group::ListMembers(gid, cursor, limit),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list group members failed"
                                       : r.error_msg);
                return;
            }
            std::vector<GroupMemberInfo> out;
            out.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (row.size() < 4) continue;
                GroupMemberInfo info;
                info.user_id = CellI64(row[0]);
                info.name = CellStr(row[1]);
                info.role = static_cast<int>(CellI64(row[2]));
                info.join_seq = CellI64(row[3]);
                out.push_back(std::move(info));
            }
            cb(true, std::move(out), {});
        });
}

void GroupDao::ListUserGroups(SeriesWork* cur, int64_t user_id,
                              UserGroupsDone cb) {
    if (mysql_url_.empty() || user_id <= 0) {
        if (cb) cb(true, {}, {});
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::ListUserGroups(user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list user groups failed"
                                       : r.error_msg);
                return;
            }
            std::vector<UserGroupInfo> out;
            out.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (row.size() < 4) continue;
                UserGroupInfo info;
                info.gid = CellI64(row[0]);
                info.name = CellStr(row[1]);
                info.join_seq = CellI64(row[2]);
                info.last_msg_seq = CellI64(row[3]);
                out.push_back(std::move(info));
            }
            cb(true, std::move(out), {});
        });
}

void GroupDao::RemoveMember(SeriesWork* cur, int64_t gid, int64_t user_id,
                            Done cb) {
    if (mysql_url_.empty() || gid <= 0 || user_id <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::DeleteMember(gid, user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::UpdateMemberRole(SeriesWork* cur, int64_t gid, int64_t user_id,
                                int role, Done cb) {
    if (mysql_url_.empty() || gid <= 0 || user_id <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::UpdateMemberRole(gid, user_id, role),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::UpdateOwner(SeriesWork* cur, int64_t gid, int64_t owner_id,
                           Done cb) {
    if (mysql_url_.empty() || gid <= 0 || owner_id <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::UpdateOwner(gid, owner_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::DeleteAllMembers(SeriesWork* cur, int64_t gid, Done cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::DeleteAllMembers(gid),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::DeleteGroupInfo(SeriesWork* cur, int64_t gid, Done cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::DeleteInfo(gid),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::UpsertGroupSession(SeriesWork* cur,
                                  const std::string& session_id, int64_t gid,
                                  Done cb) {
    if (mysql_url_.empty() || session_id.empty() || gid <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::session::UpsertGroup(session_id, gid, 0),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::DeleteGroupSession(SeriesWork* cur,
                                  const std::string& session_id, Done cb) {
    if (mysql_url_.empty() || session_id.empty()) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::session::DeleteGroupSession(session_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            FinishDone(cb, true, r);
        });
}

void GroupDao::FindOldestOtherMember(
    SeriesWork* cur, int64_t gid, int64_t exclude_uid,
    std::function<void(bool ok, bool found, int64_t user_id, std::string err)>
        cb) {
    if (mysql_url_.empty() || gid <= 0) {
        if (cb) cb(true, false, 0, {});
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::group::SelectOldestOtherMember(gid, exclude_uid),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, false, 0,
                   r.error_msg.empty() ? "query next owner failed"
                                       : r.error_msg);
                return;
            }
            if (r.rows.empty() || r.rows[0].empty()) {
                cb(true, false, 0, {});
                return;
            }
            cb(true, true, CellI64(r.rows[0][0]), {});
        });
}

}  // namespace zvcast
