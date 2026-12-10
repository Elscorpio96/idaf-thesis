"""IDAF-TB scenario catalogue: the nine scenarios of the architecture draft plus three compound ones.

Names, labels and intensity levels are copied from the architecture draft's scenario table and the
methodology (v1.0, frozen 2026-12-09). Durations are implementation choices made here and are
recorded in docs/prep_procedure.md.
"""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class Scenario:
    name: str
    label: str            # ground-truth class written to the label log
    family: str           # malicious | benign_fault | availability | compound
    intensities: tuple    # ordered from stealthiest/mildest to burst/most severe
    duration_min: tuple   # (min, max) active window in minutes
    how: str              # injection method (what the injector does)


SCENARIOS: dict[str, Scenario] = {s.name: s for s in [
    Scenario("unauthorized_overwrite", "malicious:modification", "malicious",
             ("single_file", "directory", "bulk"), (2, 6),
             "HDFS API overwrite with valid credentials from an unusual host, user or time"),
    Scenario("silent_tampering", "malicious:tampering", "malicious",
             ("1_byte", "1_block", "many_blocks"), (2, 6),
             "bytes changed directly in DataNode block files, bypassing the HDFS API"),
    Scenario("malicious_insertion", "malicious:insertion", "malicious",
             ("0.1pct", "1pct", "10pct"), (2, 6),
             "fake or poisoned records appended to datasets through the API"),
    Scenario("ransomware_rewrite", "malicious:encryption", "malicious",
             ("slow", "burst"), (3, 8),
             "a directory read, encrypted and rewritten in place"),
    Scenario("mass_deletion", "malicious:deletion", "malicious",
             ("slow", "burst"), (2, 6),
             "bulk deletes by a compromised account"),
    Scenario("accidental_corruption", "benign:corruption", "benign_fault",
             ("low", "high"), (3, 8),
             "random bit flips in block files on a DataNode whose emulator replays a failing drive"),
    Scenario("node_failure", "availability:node", "availability",
             ("one_node", "two_nodes"), (3, 8),
             "DataNode container killed (sudden) or after a precursor phase (gradual)"),
    Scenario("resource_exhaustion", "availability:resource", "availability",
             ("80pct", "95pct", "100pct"), (3, 8),
             "disk filled, CPU and memory stressed with stress-ng"),
    Scenario("network_fault", "availability:network", "availability",
             ("loss_5pct", "loss_20pct", "partition"), (3, 8),
             "packet loss, latency or partition with tc netem"),
    Scenario("compound_attack_on_failing_node", "compound:attack_on_failing_node", "compound",
             ("single_file", "directory", "bulk"), (6, 10),
             "unauthorized overwrite of blocks with a replica on a DataNode replaying a failing drive"),
    Scenario("compound_exhaustion_as_cover", "compound:exhaustion_as_cover", "compound",
             ("1_block", "many_blocks"), (6, 10),
             "resource exhaustion on one node, then silent tampering on another inside that window"),
    Scenario("compound_fault_masked_corruption", "compound:fault_masked_corruption", "compound",
             ("low", "high"), (6, 10),
             "benign bit flips on a degrading disk while malicious overwrites run on another node"),
]}

MALICIOUS = [n for n, s in SCENARIOS.items() if s.family == "malicious"]
AVAILABILITY = [n for n, s in SCENARIOS.items() if s.family == "availability"]
COMPOUND = [n for n, s in SCENARIOS.items() if s.family == "compound"]

# Scenarios whose target node must run a failing-drive trajectory in the disk-health emulator.
NEEDS_FAILING_DISK = {"accidental_corruption", "compound_attack_on_failing_node", "compound_fault_masked_corruption"}
