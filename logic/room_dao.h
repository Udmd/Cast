#pragma once

#include <functional>
#include <string>
#include <vector>

#include "wf_mysql.h"

namespace zvcast {

struct Chatroom {
    int64_t room_id{0};
    std::string name;
    std::string description;
    int64_t owner_id{0};
    int max_members{0};
    int64_t created_at{0};
};

struct UserRoomInfo {
    Chatroom room;
    int64_t last_msg_seq{0};
};

class RoomDao {
   public:
    explicit RoomDao(std::string mysql_url) : mysql_url_(std::move(mysql_url)) {}

    using Done = std::function<void(bool ok, Chatroom room, std::string err)>;
    using BoolDone = std::function<void(bool ok, std::string err)>;
    using MemberDone = std::function<void(bool ok, bool member, std::string err)>;
    using ListDone =
        std::function<void(bool ok, std::vector<UserRoomInfo> rooms,
                           std::string err)>;
    using ListRoomsDone =
        std::function<void(bool ok, std::vector<Chatroom> rooms,
                           int64_t total, std::string err)>;

    void CreateRoom(SeriesWork* cur, const std::string& name,
                    const std::string& description, int64_t owner_id,
                    int max_members, Done cb);
    // 管理端建房：同一 MySQL 事务内 INSERT room + INSERT room_member(role=2)。
    void CreateRoomWithOwnerRole(SeriesWork* cur, const std::string& name,
                                 const std::string& description,
                                 int64_t owner_id, int max_members, Done cb);
    void GetRoomById(SeriesWork* cur, int64_t room_id, Done cb);
    // 订阅 / 退订 room_member（只写 MySQL，不改在线状态）。
    void JoinRoom(SeriesWork* cur, int64_t room_id, int64_t user_id,
                  BoolDone cb);
    void LeaveRoom(SeriesWork* cur, int64_t room_id, int64_t user_id,
                   BoolDone cb);
    void IsMember(SeriesWork* cur, int64_t room_id, int64_t user_id,
                  MemberDone cb);
    void ListUserRooms(SeriesWork* cur, int64_t user_id, ListDone cb);
    // 管理端房间分页列表（按 room.id 升序）。
    void ListRooms(SeriesWork* cur, int64_t offset, int limit,
                   ListRoomsDone cb);

   private:
    std::string mysql_url_;
};

}  // namespace zvcast
