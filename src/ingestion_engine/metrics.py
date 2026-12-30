from dataclasses import dataclass

@dataclass
class PipelineMetrics:
    received: int = 0
    accepted: int = 0
    duplicates: int = 0
    quarantined: int = 0
    retries: int = 0

    def snapshot(self) -> dict[str, int]:
        return {"received": self.received, "accepted": self.accepted,
                "duplicates": self.duplicates, "quarantined": self.quarantined,
                "retries": self.retries}
