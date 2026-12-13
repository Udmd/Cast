#include "snappy-sinksource.h"

// 本地 libsnappy 常以 -fno-rtti 编译，workflow-kafka 却开了 RTTI 并继承
// snappy::Sink/Source，链接时缺 typeinfo。本 TU 用弱符号补上，不与
// libsnappy 的强析构冲突。
namespace snappy {

__attribute__((weak)) Sink::~Sink() {}
__attribute__((weak)) Source::~Source() {}

}  // namespace snappy
