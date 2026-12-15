"""生成 SparkDesk 发布 zip。

用法: python3 scripts/pack.py [版本号]
不带版本号时默认用当天日期 yyyyMMdd。
"""
import os
import sys
import zipfile
from datetime import datetime
from pathlib import Path

BASE = Path(__file__).resolve().parent.parent

# 打进发布包的文件/目录（相对项目根），显式白名单，避免误打包敏感文件
INCLUDE = [
    'src',                              # Python 源码
    'web',                              # 前端（index.html + static）
    'spark-web.sh',
    'conf/spark-web.conf.example',
    'conf/access_codes.txt.example',
    'README.md', 'LICENSE',
    'docs',
]


def pack(version):
    out_dir = BASE / 'dist'
    out_dir.mkdir(exist_ok=True)
    out = out_dir / 'sparkdesk-{}.zip'.format(version)
    if out.exists():
        out.unlink()
    with zipfile.ZipFile(out, 'w', zipfile.ZIP_DEFLATED) as z:
        for item in INCLUDE:
            path = BASE / item
            if path.is_dir():
                for f in sorted(path.rglob('*')):
                    if not f.is_file():
                        continue
                    if '__pycache__' in f.parts or f.suffix == '.pyc':
                        continue
                    z.write(str(f), str(f.relative_to(BASE)).replace(os.sep, '/'))
            elif path.is_file():
                z.write(str(path), item)
            else:
                print('警告: 未找到 {}'.format(item), file=sys.stderr)
    print('已生成: {}'.format(out))


if __name__ == '__main__':
    version = sys.argv[1] if len(sys.argv) > 1 else datetime.now().strftime('%Y%m%d')
    pack(version)
