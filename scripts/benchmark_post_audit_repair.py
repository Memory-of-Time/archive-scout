"""Offline synthetic repair scaling check; never contacts Wayback."""
from __future__ import annotations
import argparse
import hashlib
import json
import sys
import tempfile
import time
import tracemalloc
from pathlib import Path
from threading import Event

sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
from archive_scout.database.connection import open_database
from archive_scout.database.repositories import get_or_create_target, get_or_create_keyword_set, start_scan_run, upsert_document, save_match
from archive_scout.scanning.repair import repair_historical_run
from archive_scout.utils import utc_now, hash_text


def main():
    parser=argparse.ArgumentParser()
    parser.add_argument("--documents",type=int,default=5000)
    parser.add_argument("--other-captures",type=int,default=100000)
    args=parser.parse_args()
    word="\u59dc\u56fd\u6a1f"
    body=("<html><body>"+word+" sample historical fixture</body></html>").encode()+b"\xff"
    sha=hashlib.sha256(body).hexdigest()
    with tempfile.TemporaryDirectory(prefix="scout-repair-benchmark-") as tmp:
        root=Path(tmp)
        db=open_database(root)
        target=get_or_create_target(db,"example.com/*")
        run=start_scan_run(db,get_or_create_keyword_set(db,"fixture",[word]),"historical fixture",1,"all",{"rules":[word]})
        now=utc_now()
        # A shared immutable fixture isolates SQLite/decoder overhead. This does
        # not represent cold disk traversal of millions of separate files.
        path=root/"fixture.txt"
        path.write_bytes(body)
        old=body.decode("latin-1")
        with db:
            db.executemany("""INSERT INTO captures(original_url,timestamp,target_id,query_signature,mimetype,state,created_at,updated_at)
                VALUES(?,?,?,?,?,?,?,?)""",((f"http://example.com/{i}", "20000101000000",target,"benchmark",
                "text/html","downloaded" if i<args.documents else "pending",now,now)
                for i in range(args.documents+args.other_captures)))
            for capture_id in range(1,args.documents+1):
                doc=upsert_document(db,capture_id,path,"",old,[],sha,hash_text(old),len(body))
                save_match(db,run,doc,{"score":0})
        milestones=[]
        third=max(16,args.documents//3)
        last_n=0
        tracemalloc.start()
        started=last_t=time.perf_counter()
        def progress(state):
            nonlocal last_n,last_t
            n=state["examined"]
            if n-last_n>=third or n==args.documents:
                t=time.perf_counter()
                current,peak=tracemalloc.get_traced_memory()
                milestones.append({"examined":n,"interval_documents_per_second":round((n-last_n)/(t-last_t),2),
                                   "python_heap_current_bytes":current,"python_heap_peak_bytes":peak})
                last_n,last_t=n,t
        state=repair_historical_run(db,run,Event(),callback=progress)
        elapsed=time.perf_counter()-started
        _,peak=tracemalloc.get_traced_memory()
        tracemalloc.stop()
        result={"documents":args.documents,"other_captures":args.other_captures,
                "duration_seconds":round(elapsed,3),"documents_per_second":round(args.documents/elapsed,2),
                "python_heap_peak_bytes":peak,"milestones":milestones,"repair":state,
                "matched_rows":db.execute("SELECT COUNT(*) FROM document_matches WHERE score>0").fetchone()[0],
                "unique_match_rows":db.execute("SELECT COUNT(*) FROM document_matches").fetchone()[0],
                "fixture":"warm shared tiny local file, synthetic DB; Python allocations only, not process RSS"}
        print(json.dumps(result,indent=2))
        db.close()


if __name__=="__main__":
    main()
