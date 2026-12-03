#!/usr/bin/env python3
"""Compile real record/Arrow/transport components without a full database installation."""
import argparse
import shlex
from pathlib import Path
import subprocess
from concurrent.futures import ThreadPoolExecutor


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--tsurugidb', required=True, type=Path)
    parser.add_argument('--control-build', required=True, type=Path)
    parser.add_argument('--takatori-lib', required=True, type=Path)
    parser.add_argument('--build', required=True, type=Path)
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    build = args.build.resolve()
    build.mkdir(parents=True, exist_ok=True)
    deps = args.tsurugidb.resolve()
    inc = [root/'include', root/'src', root/'experimental/dispatch/include',
           args.control_build.resolve()/'generated', build]
    inc += [p/'include' for p in deps.iterdir() if (p/'include').is_dir()]
    proto = deps/'tateyama/src'
    subprocess.run(['protoc', '-I'+str(proto), '--cpp_out='+str(build),
                    str(proto/'tateyama/proto/diagnostics.proto')], check=True)
    sources = ['test/jogasaki/dispatch/dds_arrow_test.cpp',
               'test/jogasaki/dispatch/dds_transfer_test.cpp', 'src/jogasaki/dispatch/grpc_transfer.cpp', 'src/jogasaki/dispatch/arrow_channel.cpp',
               'src/jogasaki/meta/record_meta.cpp', 'src/jogasaki/meta/external_record_meta.cpp',
               'src/jogasaki/meta/impl/record_layout_creator.cpp',
               'src/jogasaki/api/impl/record_meta.cpp', 'src/jogasaki/api/impl/field_type.cpp',
               'src/jogasaki/accessor/record_ref.cpp', 'src/jogasaki/accessor/text.cpp',
               'src/jogasaki/utils/fail.cpp']
    output = build/'dds_arrow_test'
    flags = ['c++', '-std=c++20', '-Wno-deprecated', '-ffunction-sections', '-fdata-sections',
             *['-I'+str(p) for p in inc]]
    def compile_source(source):
        obj = build/(source.replace('/', '_')+'.o')
        subprocess.run([*flags, '-c', str(root/source), '-o', str(obj)], check=True)
        return str(obj)
    with ThreadPoolExecutor(max_workers=4) as pool:
        objects = list(pool.map(compile_source, sources))
    subprocess.run(['c++', *objects,
                    '-L'+str(args.takatori_lib.resolve()), '-Wl,-rpath,'+str(args.takatori_lib.resolve()),
                    '-Wl,--gc-sections', '-larrow', '-ltakatori', '-lglog', '-lgtest', '-lgtest_main',
                    '-lpthread', str(args.control_build.resolve()/'libjogasaki_dispatch.a'),
                    *shlex.split(subprocess.check_output(['pkg-config', '--libs', 'grpc++', 'protobuf'], text=True)),
                    '-o', str(output)], check=True)
    subprocess.run([str(output)], check=True)


if __name__ == '__main__':
    main()
