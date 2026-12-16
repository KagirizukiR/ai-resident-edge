"""導入・運用スクリプト雛形（Edge側入口）。

core repo側 tools/ と名前空間を統合できるよう extend_path する。
"""
from pkgutil import extend_path

__path__ = extend_path(__path__, __name__)
