"""Network-disabled regression against the real immutable Lambda image."""
import argparse
import subprocess


PROGRAM = r'''
import copy,json,hashlib
import boto3
from datetime import date
from unittest.mock import Mock
import pandas as pd
import handler as fb
import shared.fallback_run as runner
sdk=boto3.client("s3",region_name="us-east-1",
                aws_access_key_id="offline",aws_secret_access_key="offline")
assert "IfNoneMatch" in sdk.meta.service_model.operation_model("PutObject").input_shape.members

class MemoryStore:
    def __init__(self):
        self.values={}; self.results={}
    def take(self,event):
        key=json.dumps(event,sort_keys=True)
        return (None,copy.deepcopy(self.results[key])) if key in self.results else (key,None)
    def finish(self,key,result): self.results[key]=copy.deepcopy(result)
    def save(self,value):
        raw=json.dumps(value,ensure_ascii=False).encode()
        key=hashlib.sha256(raw).hexdigest()
        self.values[key]=copy.deepcopy(value)
        return {"checkpoint_key":key,"checkpoint_sha256":key}
    def load(self,ref): return copy.deepcopy(self.values[ref["checkpoint_key"]])
store=MemoryStore()
runner.Store=lambda:store
target=date(2026,12,1)
names=pd.DataFrame([
    {"fund_code":"000001","fund_name":"Cash","fund_type":"货币型"},
    {"fund_code":"000002","fund_name":"Empty","fund_type":""},
    {"fund_code":"031836","fund_name":"New T","fund_type":""},
    {"fund_code":"032103","fund_name":"Other T","fund_type":""},
])
held=[{"fund_code":code,"trade_date":target,"unit_nav":nav,
       "ingested_at":pd.Timestamp("2026-12-01T17:00:00")}
      for code,nav in [("000001",0.3),("031836",0.8999),("032103",1.1199)]]
held.append({"fund_code":"000001","trade_date":date(2026,11,25),
             "unit_nav":0.31,"ingested_at":pd.Timestamp("2026-11-25T17:00:00")})
table=Mock()
table.scan.return_value.to_arrow.return_value.to_pandas.side_effect=lambda:pd.DataFrame(held)
catalog=Mock(); catalog.load_table.return_value=table
fb.load_catalog=lambda *a,**k:catalog
fb._latest_fund_names=lambda c:names
fb._existing_pairs=lambda *a:{(r["fund_code"],r["trade_date"]) for r in held}
writer=Mock()
def write(table,frame,**kwargs):
    held.extend(frame.assign(ingested_at=pd.Timestamp("2026-12-02T00:00:00")).to_dict("records"))
    return {"rows_appended":len(frame)}
writer.write.side_effect=write
fb.IcebergWriter=lambda **kwargs:writer
calls=[]; partial=[True]
def fetch(item,lo,hi):
    code,name=item; calls.append(code)
    data={"000001":[(target,0.3)],
          "031836":[(date(2026,11,30),0.907),(target,0.8999)],
          "032103":[(date(2026,11,30),1.119),(target,1.1199)]}.get(code,[])
    if not data:return code,None,"empty"
    return code,pd.DataFrame([{"fund_code":code,"fund_name":name,
        "trade_date":day,"unit_nav":nav,"accum_nav":nav,"daily_return_pct":0.,
        "subscription_status":"","redemption_status":""} for day,nav in data]),None
def batches(items,lo,hi,budget):
    if partial[0] and items and items[0][0]!="000001":items=items[:1]
    yield [fetch(item,lo,hi) for item in items]
fb._fetch_batches=batches
event={"trade_date":str(target),"run_id":"offline-image"}
first=fb.lambda_handler(event,None)
assert calls[:2]==["000001","031836"],calls
assert first["pending"]==2 and first["money_verify"]["complete"]
partial[0]=False
last=fb.lambda_handler(first["continuation"],None)
assert last["success"] and last["pending"]==0 and last["rows_appended"]==2,last
n=len(calls)
assert fb.lambda_handler(event,None)==first
assert fb.lambda_handler(first["continuation"],None)==last
assert len(calls)==n
assert len(held)==len({(r["fund_code"],r["trade_date"]) for r in held})
print("PASS: real image protects money verification, prioritizes new reporters, resumes exact remainder, and does not duplicate writes.")
'''


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--image", required=True)
    args = parser.parse_args()
    subprocess.run([
        "docker", "run", "--rm", "-i", "--user", "1000:1000",
        "--network", "none", "--read-only",
        "--cap-drop", "ALL", "--security-opt", "no-new-privileges",
        "--env", "WAREHOUSE_PATH=s3://offline-only/warehouse/",
        "--entrypoint", "python", args.image, "-B", "-",
    ], input=PROGRAM, text=True, check=True)
