"""ゲートウェイへのクライアント側接続。顧客VMへ配布する側。

依存は shared.wire の配線契約だけであり、サーバ側実装はimportしない。
境界はルートREADMEの配布境界を参照。
"""
from .ack import AckTransport, MockAckTransport
from .http_client import HttpCoreClient, TransportError, instruction_from_dict

__all__ = ["AckTransport", "HttpCoreClient", "MockAckTransport",
           "TransportError", "instruction_from_dict"]
