#include "kafka_producer.h"
#include "series_push.h"
#include "wf_runtime.h"

#include "workflow/WFFacilities.h"
#include "workflow/WFTaskFactory.h"
#include "workflow/Workflow.h"

#include <chrono>

#include <gtest/gtest.h>

using namespace zvcast;

TEST(KafkaProducer, UnreachableBrokerDoesNotReportDeliverySuccess) {
    InitWorkflowRuntime();
    KafkaProducer producer;
    ASSERT_TRUE(producer.Init("127.0.0.1:1", "delivery_failure_test"));

    const auto started = std::chrono::steady_clock::now();
    WFFacilities::WaitGroup wg(1);
    bool called = false;
    bool ok = true;
    SeriesWork* series = make_init_series([&]() {});
    producer.Produce(series, "key", "payload", [&](bool success) {
        called = true;
        ok = success;
        wg.done();
    });
    series->start();
    const auto st = wg.wait(8000);
    EXPECT_EQ(st, std::future_status::ready);
    EXPECT_TRUE(called);
    EXPECT_FALSE(ok);
    const auto elapsed = std::chrono::duration_cast<std::chrono::seconds>(
        std::chrono::steady_clock::now() - started);
    EXPECT_LT(elapsed.count(), 8);
}
