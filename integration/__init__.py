"""Edge雛形とゲートウェイの統合接続（配布対象）。

ここから輸出するのはクライアント側の部品だけであり、サーバ側実装は
importしない。顧客VMで integration.adapter 等をimportしても、
サーバ側コードへ到達しないことが配布境界である。
"""
from .adapter import GatewayClient, IntegrationAdapter, Prepared, Result
from .dead_letter import DeadLetterOps, DeadLetterStore
from .event_pipeline import EventPipeline
from .notes import PeriodicGenerator, PeriodicResult
from .resident_worker import ResidentWorker, build_resident_worker
from .verification_runner import VerificationConfig, VerificationRunner
from .worker import (AckOutbox, EdgeEscalationReporter,
                     MockAckTransport, PendingWorker)

__all__ = ["AckOutbox", "DeadLetterOps", "DeadLetterStore",
           "EdgeEscalationReporter",
           "EventPipeline", "GatewayClient",
           "IntegrationAdapter",
           "MockAckTransport", "PendingWorker", "PeriodicGenerator",
           "PeriodicResult", "Prepared", "ResidentWorker", "Result",
           "VerificationConfig", "VerificationRunner",
           "build_resident_worker"]
