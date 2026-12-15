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
#include "rpc_remote_catalog_fetcher.h"
#include "remote_rpc_error.h"

#include <atomic>
#include <cstdint>
#include <exception>
#include <utility>
#include <glog/logging.h>
#include <grpcpp/client_context.h>

#include <tateyama/proto/distributed_query/remote_catalog.grpc.pb.h>

#include <jogasaki/distributed_query/remote_catalog_decoder.h>
#include <jogasaki/logging.h>
#include <jogasaki/error/error_info_factory.h>
#include <jogasaki/logging_helper.h>

namespace jogasaki::distributed_query {

namespace {

namespace wire = ::tateyama::grpc::proto;

} // namespace

[[nodiscard]] static std::string next_request_id(remote_catalog_reference const& reference) {
    static std::atomic_uint64_t sequence{};
    return "catalog-" + reference.catalog_name + "-" + std::to_string(++sequence);
}

/**
 * @brief reads every response of GetRemoteCatalog into the assembler.
 * @details After the assembler rejects a response, the call is cancelled and the rest of the stream is drained.
 * @param wire_status the first rejection by the assembler, or error_code::none
 * @param wire_error the diagnostic of the rejection
 * @return the final status of the call
 * @throws std::exception if the transport fails unexpectedly
 */
[[nodiscard]] static grpc::Status read_catalog_stream(std::shared_ptr<grpc::ChannelInterface> const& channel,
                                                      std::chrono::system_clock::time_point deadline,
                                                      wire::RemoteCatalogRequest const& request,
                                                      remote_catalog_fragment_assembler& assembler,
                                                      error_code& wire_status, std::string& wire_error) {
    grpc::ClientContext context{};
    context.set_deadline(deadline);
    auto stub = wire::DistributedQueryService::NewStub(channel);
    auto reader = stub->GetRemoteCatalog(&context, request);
    wire::RemoteCatalogResponse response{};
    while (reader->Read(&response)) {
        if (wire_status != error_code::none) {
            continue; // drain after cancellation
        }
        if (auto rc = assembler.accept(response, wire_error); rc != error_code::none) {
            wire_status = rc;
            context.TryCancel();
        }
    }
    return reader->Finish();
}

/**
 * @brief decodes the assembled catalog of a successful call.
 * @return error_code::none and the catalog in result, or the decoding error with its diagnostic
 */
[[nodiscard]] static error_code finish_catalog(remote_catalog_reference const& reference,
                                               remote_catalog_fragment_assembler& assembler,
                                               remote_catalog_information& result, std::string& diagnostic) {
    remote_catalog_information decoded{};
    auto rc = assembler.finish(decoded, diagnostic);
    if (rc == error_code::none) {
        result = std::move(decoded);
        return rc;
    }
    if (rc == error_code::sql_execution_exception || rc == error_code::unsupported_runtime_feature_exception) {
        bool unsupported = rc == error_code::unsupported_runtime_feature_exception;
        LOG_LP(INFO) << "GetRemoteCatalog server:" << reference.remote_server_name
                     << " internal_code:" << (unsupported ? "UNSUPPORTED_REMOTE_CATALOG" : "INVALID_REMOTE_CATALOG")
                     << " reason:" << diagnostic;
        diagnostic = unsupported ? "[distributed-query] unsupported remote catalog definition"
                                 : "[distributed-query] invalid remote catalog definition";
    }
    return rc;
}

// The RPC lifecycle and its SQL-error mapping must preserve their current diagnostic order.
error_code rpc_remote_catalog_fetcher::fetch(remote_catalog_reference const& reference,
                                             std::shared_ptr<grpc::ChannelInterface> const& channel,
                                             std::chrono::system_clock::time_point deadline,
                                             remote_catalog_information& result, std::string& diagnostic,
                                             std::shared_ptr<error::error_info>* failure) {
    if (failure) failure->reset();
    if (!channel) {
        diagnostic = "[distributed-query] remote server channel not found";
        if (failure) {
            *failure = create_error_info(error_code::sql_execution_exception, diagnostic, status::err_not_found);
        }
        LOG_LP(INFO) << "GetRemoteCatalog server:" << reference.remote_server_name
                     << " internal_code:REMOTE_CHANNEL_NOT_FOUND";
        return error_code::sql_execution_exception;
    }
    auto started = std::chrono::steady_clock::now();
    wire::RemoteCatalogRequest request{};
    auto* metadata = request.mutable_metadata();
    metadata->mutable_protocol_version()->set_major(1);
    metadata->mutable_protocol_version()->set_minor(0);
    metadata->set_request_id(next_request_id(reference));

    remote_catalog_fragment_assembler assembler{};
    error_code wire_status = error_code::none;
    std::string wire_error{};
    grpc::Status final{};
    try {
        final = read_catalog_stream(channel, deadline, request, assembler, wire_status, wire_error);
    } catch (std::exception const& e) {
        assembler.reset();
        LOG_LP(INFO) << "GetRemoteCatalog server:" << reference.remote_server_name
                     << " internal_code:REMOTE_TRANSPORT_EXCEPTION reason:" << e.what();
        diagnostic = "[distributed-query] unexpected remote transport error";
        if (failure) {
            *failure = create_error_info(error_code::sql_execution_exception, diagnostic, status::err_unknown);
        }
        return error_code::sql_execution_exception;
    }
    auto elapsed = std::chrono::duration_cast<std::chrono::milliseconds>(std::chrono::steady_clock::now() - started);
    auto fragments = assembler.fragments();
    auto bytes = assembler.bytes();
    error_code rc = error_code::none;
    if (wire_status != error_code::none) {
        rc = wire_status;
        LOG_LP(INFO) << "GetRemoteCatalog server:" << reference.remote_server_name
                     << " internal_code:INVALID_REMOTE_CATALOG reason:" << wire_error;
        diagnostic = "[distributed-query] invalid remote catalog definition";
    } else if (!final.ok()) {
        assembler.reset();
        auto mapped = classify_remote_rpc_error(final.error_code());
        rc = mapped.code;
        diagnostic = remote_rpc_message("GetRemoteCatalog", mapped);
    } else {
        rc = finish_catalog(reference, assembler, result, diagnostic);
    }
    if (failure && !*failure && rc != error_code::none) {
        *failure = create_error_info(rc, diagnostic, status::err_unknown);
    }
    LOG_LP(INFO) << "GetRemoteCatalog request_id:" << metadata->request_id() << " catalog:" << reference.catalog_name
                 << " server:" << reference.remote_server_name << " code:" << rc
                 << " grpc_status:" << final.error_code() << " grpc_message:" << final.error_message()
                 << " fragments:" << (rc == error_code::none ? fragments : 0)
                 << " response_bytes:" << (rc == error_code::none ? bytes : 0) << " request_bytes:" << request.ByteSizeLong()
                 << " elapsed_ms:" << elapsed.count() << (rc == error_code::none ? "" : " reason:" + diagnostic);
    return rc;
}

} // namespace jogasaki::distributed_query
