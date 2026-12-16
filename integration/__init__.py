"""Edge雛形とゲートウェイの統合接続（配布対象）。

ここから輸出するのはクライアント側の部品だけであり、サーバ側実装は
importしない。顧客VMで integration.adapter 等をimportしても、
サーバ側コードへ到達しないことが配布境界である。
"""
from .adapter import GatewayClient, IntegrationAdapter, Prepared, Result
from .notes import PeriodicGenerator, PeriodicResult
from .resident_worker import ResidentWorker, build_resident_worker
from .worker import AckOutbox, MockAckTransport, PendingWorker

__all__ = ["AckOutbox", "GatewayClient", "IntegrationAdapter",
           "MockAckTransport", "PendingWorker", "PeriodicGenerator",
           "PeriodicResult", "Prepared", "ResidentWorker", "Result",
           "build_resident_worker"]
