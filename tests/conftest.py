import os
import tempfile

_tmpdir = tempfile.mkdtemp(prefix="epd-test-")
os.environ["EPD_DB_PATH"] = os.path.join(_tmpdir, "test_epaper.db")
os.environ.setdefault("PYTHONPATH", os.getcwd())
# 测试里会起子进程拉起 uvicorn；避免其把日志/输出混进断言输出
os.environ.setdefault("PYTHONUNBUFFERED", "1")
