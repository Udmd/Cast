#include "service.h"

#include "logging.h"

namespace zvcast {

bool JobRunner::Init() {
    push_ = std::make_unique<PushHandler>(cfg_);
    if (!push_->Init()) {
        LOG_ERROR("[Job] PushHandler init failed");
        return false;
    }
    persist_ = std::make_unique<PersistHandler>(cfg_);
    if (!persist_->Init()) {
        LOG_ERROR("[Job] PersistHandler init failed");
        return false;
    }
    return true;
}

void JobRunner::Start() {
    push_->Start();
    persist_->Start();
    LOG_INFO("[Job] push and persist consumers started");
}

void JobRunner::Stop() {
    // 先停消费者，避免回调打到正在析构的 handler。
    if (push_) push_->Stop();
    if (persist_) persist_->Stop();
    LOG_INFO("[Job] consumers stopped");
}

}  // namespace zvcast
