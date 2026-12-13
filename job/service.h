#pragma once

#include <memory>

#include "config.h"
#include "persist_handler.h"
#include "push_handler.h"

namespace zvcast {

// Job 进程编排：同一个 topic 两个消费组。
//   Push 组推 Comet，Persist 组落 MySQL；各自提交 offset，互不等待。
class JobRunner {
   public:
    explicit JobRunner(const Config& cfg) : cfg_(cfg) {}
    bool Init();
    void Start();
    void Stop();

   private:
    Config cfg_;
    std::unique_ptr<PushHandler> push_;
    std::unique_ptr<PersistHandler> persist_;
};

}  // namespace zvcast
