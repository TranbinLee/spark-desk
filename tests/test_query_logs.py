import ast
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
import time
import types
import unittest
import json
import shlex

# 让 tests/ 下的测试能导入上一级目录的 query_logs / server 等模块
sys.path.insert(0, str(Path(__file__).resolve().parent.parent / 'src'))

import query_logs


class QueryLogTests(unittest.TestCase):
    def setUp(self):
        query_logs.LOGS.clear()

    def test_owner_and_bounds(self):
        query_logs.create('test', ('ip', 'user'))
        query_logs.append('test', 'x' * (query_logs.MAX_CHARS + 10), done=True)
        self.assertIsNone(query_logs.read('test', ('other-ip', 'user')))
        self.assertIsNone(query_logs.read('test', ('ip', 'other-user')))
        data = query_logs.read('test', ('ip', 'user'))
        self.assertEqual(len(data['text']), query_logs.MAX_CHARS)
        self.assertTrue(data['truncated'] and data['done'])

    def test_live_subprocess_and_result(self):
        # Exercise the real run_yarn function with a local child process, without Spark.
        source = (Path(__file__).resolve().parent.parent / 'src' / 'server.py').read_text(encoding='utf-8')
        tree = ast.parse(source)
        tree.body = [node for node in tree.body
                     if isinstance(node, ast.FunctionDef) and node.name == 'run_yarn']
        cfg = types.SimpleNamespace(
            METASTORE_URIS='thrift://test:9083', HADOOP_USER='test',
            SPARK_SUBMIT='spark-submit', MASTER_YARN='yarn', DEPLOY_MODE_YARN='client',
            DRIVER_MEMORY_YARN='1g', EXECUTOR_MEMORY_YARN='', EXECUTOR_CORES_YARN='',
            NUM_EXECUTORS_YARN='', ERROR_TAIL_CHARS=2000, YARN_TIMEOUT_SEC=10)
        commands = []
        child = ('import sys,time,json; print("live-marker", file=sys.stderr, flush=True); '
                 'time.sleep(1); print(json.dumps({"rows": ["private-row"], "columns": ["x"]}), flush=True)')

        def launch(cmd, **kwargs):
            commands.append(cmd)
            return subprocess.Popen([sys.executable, '-u', '-c', child], **kwargs)

        workspace = tempfile.TemporaryDirectory()
        self.addCleanup(workspace.cleanup)
        namespace = dict(CFG=cfg, os=os, tempfile=tempfile, time=time, BASE=workspace.name,
                         MAX_ROWS=10000, threading=threading, json=json, shlex=shlex, query_logs=query_logs,
                         subprocess=types.SimpleNamespace(Popen=launch, PIPE=subprocess.PIPE,
                                                          TimeoutExpired=subprocess.TimeoutExpired))
        exec(compile(tree, 'server.py', 'exec'), namespace)
        query_logs.create('test', ('ip', 'user'))
        results = []
        worker = threading.Thread(target=lambda: results.append(namespace['run_yarn']('SHOW DATABASES', log_token='test')))
        worker.start()
        deadline = time.time() + 5
        while time.time() < deadline:
            if 'live-marker' in query_logs.read('test', ('ip', 'user'))['text']:
                break
            time.sleep(.02)
        self.assertTrue(worker.is_alive(), 'Log must arrive before process completion')
        self.assertIn('live-marker', query_logs.read('test', ('ip', 'user'))['text'])
        worker.join(5)
        self.assertEqual(results[0]['rows'], ['private-row'])
        self.assertNotIn('private-row', query_logs.read('test', ('ip', 'user'))['text'])
        self.assertIn('spark.hadoop.hive.metastore.uris=thrift://test:9083', commands[0])
        logged = query_logs.read('test', ('ip', 'user'))['text'].split('执行命令：\n', 1)[1].split('\n', 1)[0]
        self.assertEqual(shlex.split(logged), commands[0])
        saved_sql = Path(commands[0][-2])
        self.assertEqual(saved_sql.parent, Path(workspace.name) / 'sql')
        self.assertEqual(saved_sql.read_text(encoding='utf-8'), 'SHOW DATABASES')


if __name__ == '__main__':
    unittest.main()
