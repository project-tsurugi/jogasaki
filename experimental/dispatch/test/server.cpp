/*
 * Copyright 2018-2026 Project Tsurugi.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// TEST ONLY: does not parse SQL, start a TX, or transfer Arrow data.
#include <jogasaki/dispatch/service.h>
#include <chrono>
#include <iostream>
#include <thread>
using namespace jogasaki::dispatch;
// This error fixture is not part of the production service API.
struct unconfigured_backend final : backend {
    void analyze(std::string, cancellation const&, analysis_done done) override {
        done({}, std::make_exception_ptr(std::runtime_error("test compiler unavailable")));
    }
    void execute(plan&, wire::Execute, cancellation&, execution_done done) override {
        done(std::make_exception_ptr(std::runtime_error("test executor unavailable")));
    }
};
struct fixture_plan : plan { std::string scenario; };
struct fixture_backend final : backend {
    void analyze(std::string sql, cancellation const& cancel, analysis_done done) override {
        // Test-only worker simulates a compiler that has not completed yet.
        bool delayed = sql == "slow_analyze";
        auto run = [sql=std::move(sql), &cancel, done=std::move(done)] {
            std::unique_ptr<plan> result;
            std::exception_ptr error;
            try {
                if (sql == "analysis_error") throw std::runtime_error("test");
                if (sql == "slow_analyze") {
                    while (!cancel.load()) std::this_thread::sleep_for(std::chrono::milliseconds(2));
                }
                auto p = std::make_unique<fixture_plan>(); p->scenario = sql;
                p->result.add_destination_symbols("compute-1");
                p->result.mutable_metadata()->set_arrow_schema("TEST_FIXTURE_NOT_ARROW");
                p->result.mutable_metadata()->set_mode(shared::Metadata::UNICAST);
                result = std::move(p);
            } catch (...) { error = std::current_exception(); }
            done(std::move(result), error);
        };
        if (delayed) std::thread(std::move(run)).detach();
        else run(); // Exercise completion inline in the gRPC reaction too.
    }
    void execute(plan& base, wire::Execute, cancellation& cancel, execution_done done) override {
        auto scenario = static_cast<fixture_plan&>(base).scenario;
        bool delayed = scenario == "stall";
        auto run = [scenario=std::move(scenario), &cancel, done=std::move(done)] {
            std::exception_ptr error;
            try {
                if (scenario == "execution_error") throw std::runtime_error("test");
                if (scenario == "stall") {
                    while (!cancel.load()) std::this_thread::sleep_for(std::chrono::milliseconds(2));
                }
            } catch (...) { error = std::current_exception(); }
            done(error);
        };
        if (delayed) std::thread(std::move(run)).detach();
        else run();
    }
};
int main(int argc, char** argv) {
    bool unavailable = argc > 1 && std::string(argv[1]) == "unconfigured";
    std::shared_ptr<backend> b = unavailable ? std::shared_ptr<backend>(std::make_shared<unconfigured_backend>())
                                           : std::shared_ptr<backend>(std::make_shared<fixture_backend>());
    service svc("dds-1", b);
    grpc::ServerBuilder builder;
    int port = 0;
    builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
    builder.RegisterService(&svc);
    auto server = builder.BuildAndStart();
    if (!server) return 1;
    std::cout << port << std::endl;
    server->Wait();
}
