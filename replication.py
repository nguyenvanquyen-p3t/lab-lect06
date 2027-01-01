"""Step-by-step, in-memory replication model based on Lecture 06 theory."""

import random
from dataclasses import dataclass, field

N = 5
POLICIES = {"none", "ryw", "mr", "mw", "wfr", "all"}


def quorum_checks(read, write):
    if type(read) is not int or type(write) is not int or not 1 <= read <= N or not 1 <= write <= N:
        raise ValueError("R và W phải là số nguyên từ 1 đến 5.")
    return {"read_write": read + write > N, "write_write": 2 * write > N}


class Unavailable(Exception):
    pass


@dataclass(frozen=True)
class Write:
    version: int
    value: str | None
    client: str
    dependencies: frozenset = frozenset()
    deleted: bool = False


@dataclass
class Replica:
    rid: int
    online: bool = True
    writes: dict = field(default_factory=dict)
    pending: dict = field(default_factory=dict)
    applied: list = field(default_factory=list)

    def merge(self, records):
        for record in records:
            if record.version not in self.writes:
                self.pending[record.version] = record
        added = []
        while True:
            ready = [record for record in self.pending.values()
                     if record.dependencies.issubset(self.writes)]
            if not ready:
                return added
            for record in sorted(ready, key=lambda record: record.version):
                self.writes[record.version] = record
                self.applied.append(record.version)
                added.append(record.version)
                del self.pending[record.version]

    def records(self):
        return list(self.writes.values()) + list(self.pending.values())

    def current(self):
        return max(self.writes.values(), key=lambda record: record.version, default=None)


def format_log(entry):
    return f"#{entry['number']} [{entry['kind']}] {entry['message']}"


class Lab:
    def __init__(self, log_stream=None):
        self.log_stream = log_stream
        self.reset()

    def reset(self):
        self.replicas = [Replica(i) for i in range(N)]
        self.sessions = {name: {"read": set(), "write": set()} for name in ["C1", "C2"]}
        self.read_quorum = self.write_quorum = 1
        self.policy = "none"
        self.version = 0
        self.round = 0
        self.rng = random.Random(7)
        self.logs = []
        self.last = None
        self.last_write = None
        self.log("RESET", "5 replica rỗng; R=1, W=1; chưa bật bảo đảm phiên.")

    def log(self, kind, message):
        entry = {"number": len(self.logs) + 1, "kind": kind, "message": message}
        self.logs.append(entry)
        if self.log_stream is not None:
            line = format_log(entry)
            try:
                print(line, file=self.log_stream, flush=True)
            except UnicodeEncodeError:
                print(line.encode("ascii", "backslashreplace").decode("ascii"),
                      file=self.log_stream, flush=True)

    def configure(self, read, write, policy, *, strict=False):
        checks = quorum_checks(read, write)
        if strict and not all(checks.values()):
            raise ValueError("Quorum không an toàn. Cần R + W > N và 2W > N.")
        if not isinstance(policy, str) or policy not in POLICIES:
            raise ValueError("Bảo đảm phiên không hợp lệ.")
        self.read_quorum, self.write_quorum, self.policy = read, write, policy
        self.last = None
        self.log("CONFIG", f"R={read}, W={write}, bảo đảm phiên={policy}.")

    def validate(self, client, start):
        if not isinstance(client, str) or client not in self.sessions:
            raise ValueError("Client phải là C1 hoặc C2.")
        if type(start) is not int or not 0 <= start < N:
            raise ValueError("Replica phải là S1 đến S5.")

    def participants(self, start, count):
        candidates = [self.replicas[(start + offset) % N] for offset in range(N)]
        online = [replica for replica in candidates if replica.online]
        if len(online) < count:
            self.log("BLOCK", f"Cần {count} phiếu, chỉ có {len(online)} replica đang bật.")
            raise Unavailable(f"Không đủ quorum: cần {count}, hiện có {len(online)} replica.")
        return online[:count]

    def ensure(self, target, required):
        if required.issubset(target.writes):
            return
        missing = required - target.writes.keys()
        # Fetch actual write sets from ONLINE replicas, never from a global archive.
        for source in self.replicas:
            if source.online and source.rid != target.rid and missing.intersection(source.writes):
                added = target.merge(source.records())
                self.log("FETCH", f"S{target.rid + 1} lấy write set từ S{source.rid + 1}: {added}.")
                missing = required - target.writes.keys()
        if missing:
            self.log("BLOCK", f"S{target.rid + 1} chưa tìm được các phiên bản phụ thuộc {sorted(missing)}.")
            raise Unavailable(f"Chưa có nguồn online cho phiên bản {sorted(missing)}; từ chối thao tác để giữ bảo đảm phiên.")

    def write(self, client, start, value=None, deleted=False):
        self.validate(client, start)
        if not deleted and (not isinstance(value, str) or not 1 <= len(value.strip()) <= 80):
            raise ValueError("Giá trị cần từ 1 đến 80 ký tự.")
        participants = self.participants(start, self.write_quorum)
        session = self.sessions[client]
        required = set()
        if self.policy in {"mw", "all"}:
            required.update(session["write"])
        if self.policy in {"wfr", "all"}:
            required.update(session["read"])
        for replica in participants:
            self.ensure(replica, required)
        self.version += 1
        record = Write(self.version, None if deleted else value.strip(), client,
                       frozenset(required), deleted)
        for replica in participants:
            replica.merge([record])
        session["write"].add(record.version)
        ids = [replica.rid for replica in participants]
        self.last_write = {"replicas": ids, "version": record.version}
        self.last = {"kind": "delete" if deleted else "write", "client": client, "start": start,
                     "version": record.version, "value": record.value, "deleted": deleted,
                     "replicas": ids, "dependencies": sorted(required), "warnings": []}
        label = "TOMBSTONE" if deleted else repr(record.value)
        self.log("DELETE" if deleted else "WRITE",
                 f"{client}: v{record.version}={label} → {self.names(ids)}; phụ thuộc {sorted(required)}.")
        return f"Đã {'xóa bằng tombstone' if deleted else 'ghi'} v{record.version} trên {self.names(ids)}."

    def read(self, client, start):
        self.validate(client, start)
        participants = self.participants(start, self.read_quorum)
        session = self.sessions[client]
        required = set()
        if self.policy in {"ryw", "all"}:
            required.update(session["write"])
        if self.policy in {"mr", "all"}:
            required.update(session["read"])
        # One responding replica must contain the required session history.
        self.ensure(participants[0], required)
        observed = {}
        for replica in participants:
            observed.update(replica.writes)
        latest = max(observed.values(), key=lambda record: record.version, default=None)
        warnings = []
        if not session["write"].issubset(observed):
            warnings.append("Read-Your-Writes: chưa thấy đủ các ghi của chính client.")
        if not session["read"].issubset(observed):
            warnings.append("Monotonic Reads: lần đọc này thiếu lịch sử client đã thấy.")
        session["read"].update(observed)
        ids = [replica.rid for replica in participants]
        overlap = sorted(set(ids).intersection(self.last_write["replicas"])) if self.last_write else []
        self.last = {"kind": "read", "client": client, "start": start,
                     "version": latest.version if latest else 0,
                     "value": latest.value if latest else None, "deleted": bool(latest and latest.deleted),
                     "replicas": ids, "dependencies": sorted(required), "warnings": warnings,
                     "overlap": overlap, "observed": sorted(observed)}
        self.log("READ", f"{client} đọc {self.names(ids)} → v{self.last['version']}; giao với lần ghi trước: {self.names(overlap) or 'rỗng'}.")
        for warning in warnings:
            self.log("WARNING", warning)
        return f"{client} đọc được v{self.last['version']} từ {self.names(ids)}."

    @staticmethod
    def names(ids):
        return ", ".join(f"S{rid + 1}" for rid in ids)

    def sync(self, source, target, mode="push"):
        if type(source) is not int or type(target) is not int or not 0 <= source < N or not 0 <= target < N or source == target:
            raise ValueError("Chọn hai replica khác nhau từ S1 đến S5.")
        if not isinstance(mode, str) or mode not in {"push", "pull", "push-pull"}:
            raise ValueError("Kiểu đồng bộ không hợp lệ.")
        a, b = self.replicas[source], self.replicas[target]
        if not a.online or not b.online:
            raise Unavailable("Cả hai replica phải đang bật để đồng bộ.")
        old_a, old_b = a.records(), b.records()
        added_a = a.merge(old_b) if mode in {"pull", "push-pull"} else []
        added_b = b.merge(old_a) if mode in {"push", "push-pull"} else []
        self.log("SYNC", f"{mode}: S{source + 1} nhận {added_a}; S{target + 1} nhận {added_b}.")
        return "Đã trao đổi write set."

    def gossip(self):
        online = [replica.rid for replica in self.replicas if replica.online]
        if len(online) < 2:
            raise Unavailable("Cần ít nhất 2 replica đang bật để gossip.")
        self.round += 1
        self.log("GOSSIP", f"Bắt đầu vòng {self.round}; mỗi replica chọn một peer ngẫu nhiên.")
        for source in online:
            target = self.rng.choice([rid for rid in online if rid != source])
            self.sync(source, target, "push-pull")
        return f"Đã thực hiện vòng gossip {self.round}."

    def toggle(self, rid):
        if type(rid) is not int or not 0 <= rid < N:
            raise ValueError("Replica phải là S1 đến S5.")
        replica = self.replicas[rid]
        replica.online = not replica.online
        self.log("NODE", f"S{rid + 1} đã {'bật' if replica.online else 'tắt'}; giữ dữ liệu RAM khi bật lại.")
        return f"S{rid + 1} đã {'bật' if replica.online else 'tắt'}."

    def demo(self, scenario):
        allowed = {"stale", "ryw", "mr", "mw", "wfr", "quorum", "unsafe", "tombstone",
                   "read_heavy", "write_heavy", "crash"}
        if not isinstance(scenario, str) or scenario not in allowed:
            raise ValueError("Ví dụ không hợp lệ.")
        self.reset()
        if scenario == "read_heavy":
            self.configure(1, 5, "none", strict=True)
            self.write("C1", 0, "Alice")
            for start in range(N):
                self.read("C2", start)
        elif scenario == "write_heavy":
            self.configure(4, 3, "none", strict=True)
            for start in range(N):
                self.write("C1", start, f"x{start + 1}")
            self.read("C2", 1)
        elif scenario == "crash":
            self.configure(3, 3, "none", strict=True)
            self.toggle(3)
            self.toggle(4)
            self.write("C1", 0, "Alice")
            self.read("C2", 0)
            self.toggle(2)
            try:
                self.write("C1", 0, "Bob")
            except Unavailable:
                self.log("VERIFY", "Không đủ phiếu ghi. Bật lại S3 để tiếp tục.")
        elif scenario in {"quorum", "unsafe"}:
            size = 3 if scenario == "quorum" else 2
            self.configure(size, size, "none", strict=scenario == "quorum")
            self.write("C1", 0, "Dữ liệu mới")
            self.read("C2", 3 if scenario == "quorum" else 2)
        elif scenario == "tombstone":
            self.write("C1", 0, "Giá trị trước khi xóa")
            self.sync(0, 2)
            self.write("C1", 0, deleted=True)
            self.sync(2, 0)  # Old value cannot replace the newer tombstone.
            self.sync(0, 2, "push-pull")
            self.read("C1", 2)
        else:
            self.write("C1", 0, "Dữ liệu mới")
            if scenario in {"mr", "wfr"}:
                self.read("C2", 0)
            if scenario != "stale":
                self.configure(1, 1, scenario)
            if scenario in {"stale", "ryw"}:
                self.read("C1", 1)
            elif scenario == "mr":
                self.read("C2", 1)
            else:
                self.write("C1" if scenario == "mw" else "C2", 1, "Cập nhật phụ thuộc")
        return "Đã chạy ví dụ; xem replica, kết quả và nhật ký từng bước."

    def state(self):
        replicas = []
        for replica in self.replicas:
            latest = replica.current()
            replicas.append({"id": replica.rid, "online": replica.online,
                             "version": latest.version if latest else 0,
                             "value": latest.value if latest else None,
                             "deleted": bool(latest and latest.deleted),
                             "applied": replica.applied.copy(), "pending": sorted(replica.pending)})
        online = [replica for replica in replicas if replica["online"]]
        versions = {(replica["version"], replica["value"], replica["deleted"]) for replica in online}
        histories = {tuple(sorted(replica["applied"])) for replica in online}
        return {"n": N, "read": self.read_quorum, "write": self.write_quorum, "policy": self.policy,
                "quorum": quorum_checks(self.read_quorum, self.write_quorum),
                "replicas": replicas, "sessions": {name: {kind: sorted(ids) for kind, ids in session.items()}
                                                   for name, session in self.sessions.items()},
                "converged": bool(online) and len(versions) == 1 and len(histories) == 1,
                "round": self.round, "last": self.last, "logs": self.logs[-300:]}
