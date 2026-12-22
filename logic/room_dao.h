#pragma once

#include <functional>
#include <string>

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

class RoomDao {
   public:
    explicit RoomDao(std::string mysql_url) : mysql_url_(std::move(mysql_url)) {}

    using Done = std::function<void(bool ok, Chatroom room, std::string err)>;

    void CreateRoom(SeriesWork* cur, const std::string& name,
                    const std::string& description, int64_t owner_id,
                    int max_members, Done cb);
    void GetRoomById(SeriesWork* cur, int64_t room_id, Done cb);

   private:
    std::string mysql_url_;
};

}  // namespace zvcast
