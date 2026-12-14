from workers.evidence import proof
from workers.sources import ranges


class SequenceGap(ValueError):
    pass


class EventConflict(ValueError):
    pass


def initialize(db):
    db.executescript("""
        CREATE TABLE IF NOT EXISTS cursors(
            source TEXT,boot TEXT,last INTEGER,PRIMARY KEY(source,boot)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS fingerprints(
            source TEXT,boot TEXT,seq INTEGER,digest TEXT,
            PRIMARY KEY(source,boot,seq)) WITHOUT ROWID;
        CREATE TABLE IF NOT EXISTS consumed(
            purpose TEXT,token TEXT,digest TEXT,PRIMARY KEY(purpose,token)) WITHOUT ROWID;
    """)


def capture(value, key, tasks):
    if value["kind"] != "events":
        return None
    events, tokens = {}, set()
    for part in value["streams"]:
        context = [part[k] for k in ("route","model","target","group","revision")]
        for row in part["events"]:
            seq = row["source"], row["boot"], row["seq"]
            events[seq] = proof(key, [value["cluster"], context, row])
            for name in ("work","logical"):
                if name in row:
                    tokens.add(proof(key, [name,row[name]]))
    return ranges(value), events, tokens, {path:proof(key,body) for path, body, _ in tasks}


def historical(value, key):
    if value["kind"] != "events":
        return None
    paths = {"usage":"/v1/insights/usage", "shadow":"/v1/shadow",
             "plan":"/v1/plans/"+value.get("plan", "")+"/windows", "deployment":"/v1/compute/windows"}
    tasks = [(paths[k], {"legacy":True}, None) for k in value["outputs"]]
    return capture(value, key, tasks)


def advance(db, evidence):
    streams, events, tokens, purposes = evidence
    for stream in streams:
        pair = stream["source"], stream["boot"]
        row = db.execute("SELECT last FROM cursors WHERE source=? AND boot=?", pair).fetchone()
        if row and stream["first"] > row[0]+1:
            raise SequenceGap()
        db.execute("INSERT INTO cursors VALUES(?,?,?) ON CONFLICT(source,boot) DO UPDATE SET last=max(last,excluded.last)",
                   (*pair,stream["last"]))
    for seq, digest in events.items():
        added = db.execute("INSERT OR IGNORE INTO fingerprints VALUES(?,?,?,?)", (*seq,digest))
        if not added.rowcount and db.execute("SELECT digest FROM fingerprints WHERE source=? AND boot=? AND seq=?", seq).fetchone()[0] != digest:
            raise EventConflict()
    for purpose, digest in purposes.items():
        for token in tokens:
            added = db.execute("INSERT OR IGNORE INTO consumed VALUES(?,?,?)", (purpose,token,digest))
            if not added.rowcount and db.execute("SELECT digest FROM consumed WHERE purpose=? AND token=?", (purpose,token)).fetchone()[0] != digest:
                raise EventConflict()
