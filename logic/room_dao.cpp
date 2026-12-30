#include "room_dao.h"

#include <ctime>
#include <utility>

#include "mysql_txn.h"

#include "sql/room_sql.h"

namespace zvcast {
namespace {

Chatroom RoomFromRow(const std::vector<protocol::MySQLCell>& row) {
    Chatroom room;
    if (row.size() >= 6) {
        room.room_id = CellI64(row[0]);
        room.name = CellStr(row[1]);
        room.description = CellStr(row[2]);
        room.owner_id = CellI64(row[3]);
        room.max_members = static_cast<int>(CellI64(row[4]));
        room.created_at = CellI64(row[5]);
    }
    return room;
}

}  // namespace

void RoomDao::GetRoomById(SeriesWork* cur, int64_t room_id, Done cb) {
    if (mysql_url_.empty() || room_id <= 0) {
        if (cb) cb(false, Chatroom{}, "room not found");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::room::SelectRoomById(room_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, Chatroom{},
                   r.error_msg.empty() ? "query room failed" : r.error_msg);
                return;
            }
            if (r.rows.empty()) {
                cb(false, Chatroom{}, "room not found");
                return;
            }
            cb(true, RoomFromRow(r.rows[0]), {});
        });
}

void RoomDao::CreateRoom(SeriesWork* cur, const std::string& name,
                         const std::string& description, int64_t owner_id,
                         int max_members, Done cb) {
    if (mysql_url_.empty() || name.empty() || owner_id <= 0) {
        if (cb) cb(false, Chatroom{}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_,
        sql::room::InsertRoom(name, description, owner_id, max_members),
        [this, cur, name, description, owner_id, max_members,
         cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, Chatroom{},
                   r.error_msg.empty() ? "create room failed" : r.error_msg);
                return;
            }
            const int64_t room_id = static_cast<int64_t>(r.insert_id);
            if (room_id <= 0) {
                cb(false, Chatroom{}, "create room failed: invalid insert id");
                return;
            }
            push_mysql_query(
                cur, mysql_url_, sql::room::InsertMember(room_id, owner_id),
                [this, cur, room_id, cb = std::move(cb)](
                    WFMySQLTask*, const MySQLQueryResult& m) {
                    if (!m.success) {
                        Chatroom room;
                        room.room_id = room_id;
                        cb(false, room,
                           m.error_msg.empty() ? "add room owner failed"
                                               : m.error_msg);
                        return;
                    }
                    push_mysql_query(
                        cur, mysql_url_, sql::room::SelectRoomById(room_id),
                        [room_id, cb = std::move(cb)](
                            WFMySQLTask*, const MySQLQueryResult& s) {
                            if (!s.success || s.rows.empty()) {
                                Chatroom room;
                                room.room_id = room_id;
                                cb(true, room, {});
                                return;
                            }
                            cb(true, RoomFromRow(s.rows[0]), {});
                        });
                });
        });
}
void RoomDao::CreateRoomWithOwnerRole(SeriesWork* cur, const std::string& name,
                                      const std::string& description,
                                      int64_t owner_id, int max_members,
                                      Done cb) {
    if (mysql_url_.empty() || name.empty() || owner_id <= 0) {
        if (cb) cb(false, Chatroom{}, "invalid arguments");
        return;
    }
    std::vector<MySQLTransactionStep> steps;
    MySQLTransactionStep insert_room;
    insert_room.name = "insert_room";
    insert_room.sql =
        sql::room::InsertRoom(name, description, owner_id, max_members);
    steps.push_back(std::move(insert_room));
    MySQLTransactionStep insert_member;
    insert_member.name = "insert_owner_member";
    insert_member.sql =
        sql::room::InsertOwnerMemberByLastInsertId(owner_id, 2);
    steps.push_back(std::move(insert_member));
    push_mysql_transaction(
        cur, mysql_url_, std::move(steps),
        [name, description, owner_id, max_members, cb = std::move(cb)](
            WFMySQLTask*, const MySQLTransactionResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, Chatroom{},
                   r.error_msg.empty() ? "create room failed" : r.error_msg);
                return;
            }
            int64_t room_id = 0;
            if (!r.step_results.empty()) {
                room_id = static_cast<int64_t>(r.step_results[0].insert_id);
            }
            if (room_id <= 0) {
                cb(false, Chatroom{}, "create room failed: invalid insert id");
                return;
            }
            Chatroom room;
            room.room_id = room_id;
            room.name = name;
            room.description = description;
            room.owner_id = owner_id;
            room.max_members = max_members;
            room.created_at = static_cast<int64_t>(std::time(nullptr));
            cb(true, room, {});
        });
}

void RoomDao::JoinRoom(SeriesWork* cur, int64_t room_id, int64_t user_id,
                       BoolDone cb) {
    if (mysql_url_.empty() || room_id <= 0 || user_id <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::room::InsertMember(room_id, user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            cb(r.success, r.success ? std::string()
                                    : (r.error_msg.empty()
                                           ? std::string("join room failed")
                                           : r.error_msg));
        });
}

void RoomDao::LeaveRoom(SeriesWork* cur, int64_t room_id, int64_t user_id,
                        BoolDone cb) {
    if (mysql_url_.empty() || room_id <= 0 || user_id <= 0) {
        if (cb) cb(false, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::room::DeleteMember(room_id, user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            cb(r.success, r.success ? std::string()
                                    : (r.error_msg.empty()
                                           ? std::string("leave room failed")
                                           : r.error_msg));
        });
}

void RoomDao::IsMember(SeriesWork* cur, int64_t room_id, int64_t user_id,
                       MemberDone cb) {
    if (mysql_url_.empty() || room_id <= 0 || user_id <= 0) {
        if (cb) cb(true, false, {});
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::room::SelectMember(room_id, user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, false,
                   r.error_msg.empty() ? "query room member failed"
                                       : r.error_msg);
                return;
            }
            cb(true, !r.rows.empty(), {});
        });
}

void RoomDao::ListUserRooms(SeriesWork* cur, int64_t user_id, ListDone cb) {
    if (mysql_url_.empty() || user_id <= 0) {
        if (cb) cb(false, {}, "invalid arguments");
        return;
    }
    push_mysql_query(
        cur, mysql_url_, sql::room::ListUserRooms(user_id),
        [cb = std::move(cb)](WFMySQLTask*, const MySQLQueryResult& r) {
            if (!cb) return;
            if (!r.success) {
                cb(false, {},
                   r.error_msg.empty() ? "list user rooms failed"
                                       : r.error_msg);
                return;
            }
            std::vector<UserRoomInfo> out;
            out.reserve(r.rows.size());
            for (const auto& row : r.rows) {
                if (row.size() < 7) continue;
                UserRoomInfo info;
                info.room.room_id = CellI64(row[0]);
                info.room.name = CellStr(row[1]);
                info.room.description = CellStr(row[2]);
                info.room.owner_id = CellI64(row[3]);
                info.room.max_members = static_cast<int>(CellI64(row[4]));
                info.room.created_at = CellI64(row[5]);
                info.last_msg_seq = CellI64(row[6]);
                if (info.room.room_id > 0) out.push_back(std::move(info));
            }
            cb(true, std::move(out), {});
        });
}

void RoomDao::ListRooms(SeriesWork* cur, int64_t offset, int limit,
                        ListRoomsDone cb) {
    if (mysql_url_.empty()) {
        if (cb) cb(false, {}, 0, "room store unavailable");
        return;
    }
    if (offset < 0) offset = 0;
    if (limit <= 0) limit = 20;
    if (limit > 200) limit = 200;
    push_mysql_query(
        cur, mysql_url_, sql::room::CountRooms(),
        [this, cur, offset, limit, cb = std::move(cb)](
            WFMySQLTask*, const MySQLQueryResult& c) {
            if (!c.success) {
                if (cb) {
                    cb(false, {}, 0,
                       c.error_msg.empty() ? "count rooms failed"
                                           : c.error_msg);
                }
                return;
            }
            int64_t total = 0;
            if (!c.rows.empty() && !c.rows[0].empty()) {
                total = CellI64(c.rows[0][0]);
            }
            push_mysql_query(
                cur, mysql_url_, sql::room::ListRooms(offset, limit),
                [total, cb = std::move(cb)](WFMySQLTask*,
                                            const MySQLQueryResult& r) {
                    if (!cb) return;
                    if (!r.success) {
                        cb(false, {}, 0,
                           r.error_msg.empty() ? "list rooms failed"
                                               : r.error_msg);
                        return;
                    }
                    std::vector<Chatroom> rooms;
                    rooms.reserve(r.rows.size());
                    for (const auto& row : r.rows) {
                        Chatroom room = RoomFromRow(row);
                        if (room.room_id > 0) rooms.push_back(std::move(room));
                    }
                    cb(true, std::move(rooms), total, {});
                });
        });
}

}  // namespace zvcast
