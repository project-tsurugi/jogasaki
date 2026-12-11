if(NOT TARGET sharksfin-${SHARKSFIN_IMPLEMENTATION})
    message(FATAL_ERROR "sharksfin implementation \"sharksfin-${SHARKSFIN_IMPLEMENTATION}\" not found")
endif()

set(SqlProtoFiles
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/sql/common.proto
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/sql/request.proto
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/sql/response.proto
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/sql/error.proto
        )

set(MetadataProtoFiles
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/metadata/common.proto
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/metadata/storage.proto
        )

set(DistributedQueryProtoFiles
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/distributed_query/portable_type.proto
        )

set(KvsserviceProtoFiles
        ${CMAKE_SOURCE_DIR}/src/tateyama/proto/kvs/data.proto
        ${CMAKE_SOURCE_DIR}/src/tateyama/proto/kvs/request.proto
        ${CMAKE_SOURCE_DIR}/src/tateyama/proto/kvs/response.proto
        ${CMAKE_SOURCE_DIR}/src/tateyama/proto/kvs/transaction.proto
        )

# By default, PROTOBUF_GENERATE_CPP generates file path for .pb.cc as if they are in the same directory.
# Work-around this with PROTOBUF_GENERATE_CPP_APPEND_PATH
set(PROTOBUF_GENERATE_CPP_APPEND_PATH OFF)

PROTOBUF_GENERATE_CPP(SqlProtobufSources SqlProtobufHeaders ${SqlProtoFiles})
PROTOBUF_GENERATE_CPP(MetadataProtobufSources MetadataProtobufHeaders ${MetadataProtoFiles})
PROTOBUF_GENERATE_CPP(DistributedQueryProtobufSources DistributedQueryProtobufHeaders ${DistributedQueryProtoFiles})
PROTOBUF_GENERATE_CPP(KvsserviceProtobufSources KvsserviceProtobufHeaders ${KvsserviceProtoFiles})

set(GENERATED_SQL_PROTO_SRCS ${SqlProtobufSources})
set(GENERATED_METADATA_PROTO_SRCS ${MetadataProtobufSources})
set(GENERATED_DISTRIBUTED_QUERY_PROTO_SRCS ${DistributedQueryProtobufSources})

set(GENERATED_KVSSERVICE_PROTO_SRCS ${KvsserviceProtobufSources})

# Data dispatch (distributed shuffle) protocol. It contains gRPC services, so it is generated only with gRPC.
set(DispatchProtoFiles
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/dispatch/common.proto
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/dispatch/control.proto
        ${CMAKE_SOURCE_DIR}/src/jogasaki/proto/dispatch/transfer.proto
)
set(DispatchProtobufGenerated)
set(GENERATED_DISPATCH_PROTO_SRCS)
if(ENABLE_GRPC)
    find_program(DISPATCH_GRPC_CPP_PLUGIN grpc_cpp_plugin REQUIRED)
    protobuf_generate(
            LANGUAGE cpp
            OUT_VAR DispatchProtobufMessages
            PROTOS ${DispatchProtoFiles}
            IMPORT_DIRS ${CMAKE_SOURCE_DIR}/src
            PROTOC_OUT_DIR ${CMAKE_BINARY_DIR}/src
    )
    protobuf_generate(
            LANGUAGE grpc
            OUT_VAR DispatchProtobufServices
            PROTOS ${DispatchProtoFiles}
            IMPORT_DIRS ${CMAKE_SOURCE_DIR}/src
            PROTOC_OUT_DIR ${CMAKE_BINARY_DIR}/src
            GENERATE_EXTENSIONS .grpc.pb.h .grpc.pb.cc
            PLUGIN "protoc-gen-grpc=${DISPATCH_GRPC_CPP_PLUGIN}"
    )
    set(DispatchProtobufGenerated ${DispatchProtobufMessages} ${DispatchProtobufServices})
    set(GENERATED_DISPATCH_PROTO_SRCS ${DispatchProtobufGenerated})
    list(FILTER GENERATED_DISPATCH_PROTO_SRCS INCLUDE REGEX "\\.cc$")
endif()

add_custom_target(build_protos
        DEPENDS
        ${SqlProtobufSources}
        ${SqlProtoFiles}
        ${MetadataProtobufSources}
        ${SqlProtoFiles}
        ${DistributedQueryProtoFiles}
        ${DistributedQueryProtobufSources}
        ${KvsserviceProtoFiles}
        ${KvsserviceProtobufSources}
        ${DispatchProtobufGenerated}
        )

install(DIRECTORY
        ${CMAKE_BINARY_DIR}/src/jogasaki
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/jogasaki
        FILES_MATCHING
        PATTERN "proto/sql/*.pb.h"
        )

install(DIRECTORY
        ${CMAKE_BINARY_DIR}/src/tateyama
        DESTINATION ${CMAKE_INSTALL_INCLUDEDIR}/tateyama
        FILES_MATCHING
        PATTERN "proto/kvs/*.pb.h"
        )

# the default configuration of the [sql] section, read by tateyama-bootstrap from share/tsurugi/defaults
install(FILES
        ${CMAKE_CURRENT_SOURCE_DIR}/defaults/sql.ini
        DESTINATION ${CMAKE_INSTALL_DATADIR}/tsurugi/defaults
        )

file(GLOB SOURCES
        "jogasaki/*.cpp"
        "jogasaki/accessor/*.cpp"
        "jogasaki/api/*.cpp"
        "jogasaki/api/impl/*.cpp"
        "jogasaki/api/kvsservice/*.cpp"
        "jogasaki/api/kvsservice/impl/*.cpp"
        "jogasaki/api/service/*.cpp"
        "jogasaki/api/resource/*.cpp"
        "jogasaki/auth/*.cpp"
        "jogasaki/data/*.cpp"
        "jogasaki/datastore/*.cpp"
        "jogasaki/dispatch/*.cpp"
        "jogasaki/error/*.cpp"
        "jogasaki/external_log/*.cpp"
        "jogasaki/executor/*.cpp"
        "jogasaki/executor/batch/*.cpp"
        "jogasaki/executor/common/*.cpp"
        "jogasaki/executor/conv/*.cpp"
        "jogasaki/executor/dto/*.cpp"
        "jogasaki/executor/file/*.cpp"
        "jogasaki/executor/io/*.cpp"
        "jogasaki/executor/process/*.cpp"
        "jogasaki/executor/process/impl/*.cpp"
        "jogasaki/executor/expr/*.cpp"
        "jogasaki/executor/expr/details/*.cpp"
        "jogasaki/executor/process/impl/ops/*.cpp"
        "jogasaki/executor/process/impl/ops/details/*.cpp"
        "jogasaki/executor/process/abstract/*.cpp"
        "jogasaki/executor/exchange/*.cpp"
        "jogasaki/executor/exchange/aggregate/*.cpp"
        "jogasaki/executor/exchange/forward/*.cpp"
        "jogasaki/executor/exchange/group/*.cpp"
        "jogasaki/executor/exchange/shuffle/*.cpp"
        "jogasaki/executor/function/*.cpp"
        "jogasaki/executor/function/incremental/*.cpp"
        "jogasaki/executor/sequence/*.cpp"
        "jogasaki/executor/wrt/*.cpp"
        "jogasaki/index/*.cpp"
        "jogasaki/kvs/*.cpp"
        "jogasaki/memory/*.cpp"
        "jogasaki/memory/details/*.cpp"
        "jogasaki/meta/*.cpp"
        "jogasaki/meta/impl/*.cpp"
        "jogasaki/model/*.cpp"
        "jogasaki/plan/*.cpp"
        "jogasaki/recovery/*.cpp"
        "jogasaki/relay/*.cpp"
        "jogasaki/scheduler/*.cpp"
        "jogasaki/scheduler/details/*.cpp"
        "jogasaki/serializer/*.cpp"
        "jogasaki/sos/adapter/*.cpp"
        "jogasaki/storage/*.cpp"
        "jogasaki/utils/*.cpp"
        "jogasaki/dist/*.cpp"
)

file(GLOB GRPC_ENABLED_SOURCES
        "jogasaki/distributed_query/*.cpp"
        "jogasaki/dispatch/grpc/*.cpp"
        "jogasaki/udf/*.cpp"
        "jogasaki/udf/bridge/*.cpp"
        "jogasaki/udf/data/*.cpp"
        "jogasaki/udf/descriptor/*.cpp"
        "jogasaki/udf/descriptor/validation/*.cpp"
        "jogasaki/udf/log/*.cpp"
)
list(APPEND GRPC_ENABLED_SOURCES
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/expr/lob_post_processing.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/function/udf_functions.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/function/udf_support.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/relay/blob_relay_support.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/relay/blob_session_container.cpp"
)
set(GRPC_DISABLED_SOURCES
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/expr/lob_post_processing_disabled.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/function/udf_support_disabled.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/relay/blob_relay_support_disabled.cpp"
)
list(REMOVE_ITEM SOURCES ${GRPC_ENABLED_SOURCES} ${GRPC_DISABLED_SOURCES})

if(ENABLE_GRPC)
    list(APPEND SOURCES ${GRPC_ENABLED_SOURCES})
else()
    list(APPEND SOURCES ${GRPC_DISABLED_SOURCES})
endif()

list(APPEND SOURCES
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/distributed_query/operation_location.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/distributed_query/remote_process_execution_block_shape.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/distributed_query/remote_server_configuration_validation.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/distributed_query/remote_record_codec.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/distributed_query/remote_type_codec.cpp"
)

# Sources that directly depend on Apache Arrow / Parquet headers.
set(ARROW_SOURCES
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/dispatch/dds_arrow_channel.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/file/arrow_reader.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/file/arrow_writer.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/file/parquet_reader.cpp"
        "${CMAKE_CURRENT_SOURCE_DIR}/jogasaki/executor/file/parquet_writer.cpp"
)
list(REMOVE_ITEM SOURCES ${ARROW_SOURCES})

if(ENABLE_ALTIMETER)
file(GLOB SRC_ALTIMETER_ENABLED
        "jogasaki/external_log/details/*.cpp"
)
list (APPEND SOURCES ${SRC_ALTIMETER_ENABLED})
endif()

set_source_files_properties(
        ${GENERATED_SQL_PROTO_SRCS}
        ${GENERATED_METADATA_PROTO_SRCS}
        ${GENERATED_DISTRIBUTED_QUERY_PROTO_SRCS}
        ${GENERATED_KVSSERVICE_PROTO_SRCS}
        ${GENERATED_DISPATCH_PROTO_SRCS}
        PROPERTIES
        GENERATED TRUE
        COMPILE_FLAGS "-Wno-unused-parameter -Wno-array-bounds"
)
add_library(${ENGINE}
        ${SOURCES}
        ${GENERATED_SQL_PROTO_SRCS}
        ${GENERATED_METADATA_PROTO_SRCS}
        ${GENERATED_DISTRIBUTED_QUERY_PROTO_SRCS}
        ${GENERATED_KVSSERVICE_PROTO_SRCS}
        ${GENERATED_DISPATCH_PROTO_SRCS}
)

add_dependencies(${ENGINE}
        build_protos
        )

set_target_properties(${ENGINE}
        PROPERTIES
                INSTALL_RPATH "\$ORIGIN"
                OUTPUT_NAME ${export_name}
)

target_include_directories(${ENGINE}
        PRIVATE ${CMAKE_BINARY_DIR}/src
        PRIVATE .
)

# The following workaround is no longer necessary for cmake in 3.18 and later versions
if(PARQUET_VERSION VERSION_LESS 10.0.0)
  set(PARQUET_PREFIX "")
else()
  set(PARQUET_PREFIX "Parquet::")
endif()

# Interface target that carries the C++20 compile feature required by
# Apache Arrow >= 23.0. arrow_objs links to it PRIVATELY so that C++20
# is applied only to the Arrow/Parquet sources without leaking into the
# rest of jogasaki (which remains at C++17). Arrow test executables link
# to this target directly to obtain the same standard automatically.
add_library(arrow_cxx_std INTERFACE)
if(FORCE_CXX20_ARROW_OBJS)
    target_compile_features(arrow_cxx_std INTERFACE cxx_std_20)
endif()

# OBJECT library for sources that depend on Apache Arrow / Parquet headers.
# Keeping these sources in a separate target allows them to be built with
# different compile options (notably a different C++ standard) than the
# rest of jogasaki without requiring source-tree relocation.
add_library(arrow_objs OBJECT ${ARROW_SOURCES})

set_target_properties(arrow_objs PROPERTIES POSITION_INDEPENDENT_CODE ON)

add_dependencies(arrow_objs build_protos)

target_include_directories(arrow_objs
        PRIVATE ${CMAKE_BINARY_DIR}/src
        PRIVATE .
)

target_link_libraries(arrow_objs
        PRIVATE api
        PRIVATE takatori
        PRIVATE Boost::boost
        PRIVATE Boost::filesystem
        PRIVATE glog::glog
        PRIVATE ${PARQUET_PREFIX}parquet_shared
)

target_compile_definitions(arrow_objs PRIVATE BOOST_THREAD_VERSION=4)

target_link_libraries(arrow_objs PRIVATE arrow_cxx_std)

set_compile_options(arrow_objs)

target_link_libraries(${ENGINE}
        PUBLIC api
        PUBLIC ${tateyama_engine}
        PUBLIC takatori
        PUBLIC yugawara
        PRIVATE mizugaki
        PRIVATE sharksfin-${SHARKSFIN_IMPLEMENTATION}
        PRIVATE limestone
        PRIVATE tbb
        PRIVATE numa
        PRIVATE tsl::hopscotch_map
        PRIVATE Boost::boost
        PRIVATE Boost::filesystem
        PRIVATE Boost::thread
        PRIVATE Boost::container
        PRIVATE glog::glog
        PRIVATE atomic
        PRIVATE protobuf::libprotobuf
        PRIVATE arrow_objs
        PRIVATE mpdecpp
        )

if(ENABLE_GRPC)
    target_link_libraries(${ENGINE}
            PRIVATE data-relay-grpc
            PRIVATE ${GRPC_LIBRARIES}
    )
    # gRPC 1.30 (Ubuntu 22.04) exposes the callback API under grpc::experimental unless this is defined;
    # newer gRPC ignores it
    target_compile_definitions(${ENGINE} PRIVATE JOGASAKI_ENABLE_GRPC GRPC_CALLBACK_API_NONEXPERIMENTAL)
endif()

if(LIKWID_ENABLE)
    target_link_libraries(${ENGINE}
            PRIVATE likwid::likwid
            )
endif()

if(MC_QUEUE)
    target_compile_definitions(${ENGINE} PUBLIC MC_QUEUE)
endif()

if (PERFORMANCE_TOOLS)
    target_link_libraries(${ENGINE}
            PRIVATE performance-tools::api
            PRIVATE performance-tools::lib
            )
    target_compile_definitions(${ENGINE} PUBLIC PERFORMANCE_TOOLS)
endif()

if(ENABLE_ALTIMETER)
        target_link_libraries(${ENGINE}
                PRIVATE altimeter
        )
endif()

# Boost.Thread doesn't seem to allow multiple versions to coexist.
# This version definition should be shared with caller at least.
target_compile_definitions(${ENGINE} PUBLIC BOOST_THREAD_VERSION=4)

set_compile_options(${ENGINE})

install_custom(${ENGINE} ${export_name})

# for tests
add_library(jogasaki-impl INTERFACE)

target_include_directories(jogasaki-impl
        INTERFACE ${CMAKE_BINARY_DIR}/src
        INTERFACE .
        )

target_link_libraries(jogasaki-impl
        INTERFACE ${ENGINE}
        INTERFACE ${tateyama_engine}
        INTERFACE takatori
        INTERFACE yugawara
        INTERFACE sharksfin-${SHARKSFIN_IMPLEMENTATION}
        INTERFACE tbb
        INTERFACE numa
        INTERFACE tsl::hopscotch_map
        INTERFACE Boost::boost
        INTERFACE Boost::filesystem
        INTERFACE Boost::thread
        INTERFACE Boost::container
        INTERFACE glog::glog
        INTERFACE protobuf::libprotobuf
        INTERFACE mpdecpp
        )

if(ENABLE_GRPC)
    target_link_libraries(jogasaki-impl INTERFACE data-relay-grpc gRPC::grpc++)
    target_compile_definitions(jogasaki-impl INTERFACE JOGASAKI_ENABLE_GRPC GRPC_CALLBACK_API_NONEXPERIMENTAL)
endif()

if(MC_QUEUE)
    target_compile_definitions(jogasaki-impl INTERFACE MC_QUEUE)
endif()

if(LIKWID_ENABLE)
    target_link_libraries(jogasaki-impl
            INTERFACE likwid::likwid
            )
endif()

if (PERFORMANCE_TOOLS)
    target_link_libraries(jogasaki-impl
            INTERFACE performance-tools::api
            INTERFACE performance-tools::lib
            )
    target_compile_definitions(jogasaki-impl INTERFACE PERFORMANCE_TOOLS)
endif()
