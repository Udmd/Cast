#include "room_dao.h"

#include <utility>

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
}  // namespace zvcast
