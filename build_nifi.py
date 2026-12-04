"""Create a STOPPED flow in NiFi 1.28.1 using its REST API, then export it.
Only run against your own local NiFi. Requires Python standard library only.
"""
import argparse, json, os, pathlib, ssl, urllib.parse, urllib.request, urllib.error, uuid
p=argparse.ArgumentParser(); p.add_argument('--api',default='https://localhost:8443/nifi-api'); p.add_argument('--broker',default='localhost:9092'); p.add_argument('--inbox',default=str(pathlib.Path('inbox').resolve())); p.add_argument('--insecure-local',action='store_true'); p.add_argument('--output',default='tube19-v2-flow.json'); a=p.parse_args()
pathlib.Path(a.inbox).mkdir(parents=True,exist_ok=True) 
api=a.api.rstrip('/'); client=str(uuid.uuid4()); token=os.environ.get('NIFI_TOKEN','') 
if a.insecure_local and urllib.parse.urlparse(api).hostname not in ('localhost','127.0.0.1','::1'): p.error('--insecure-local only for loopback') 
ctx=ssl._create_unverified_context() if a.insecure_local else ssl.create_default_context() 
# Can also use a trusted certificate via SSL_CERT_FILE; no passwords are stored. 
def req(method,path,data=None,raw=False):
    headers={'Accept':'application/json'}
    if token: headers['Authorization']='Bearer '+token
    if data is not None: headers['Content-Type']='application/json' 
    r=urllib.request.Request(api+path,data=None if data is None else json.dumps(data).encode(),headers=headers,method=method) 
    try:
        with urllib.request.urlopen(r,context=ctx,timeout=60) as resp: b=resp.read() 
    except urllib.error.HTTPError as e: raise RuntimeError(f'{method} {path}: {e.code} {e.read().decode(errors="replace")}') from e 
    return b if raw else json.loads(b)
def rev(n=0): return {'version':n,'clientId':client}
root=req('GET','/flow/process-groups/root')['processGroupFlow']['id'] 
pg=req('POST',f'/process-groups/{root}/process-groups',{'revision':rev(),'component':{'name':'19 - London Tube Arrivals V2','position':{'x':100,'y':100}}})['id'] 
print('Created process group:',pg,flush=True)
types=req('GET','/flow/processor-types')['processorTypes']
base='/process-groups/'+pg
nodes={}
SCHEMA = pathlib.Path(__file__).with_name('arrival.schema.json').read_text(encoding='utf-8')  
def processor(key,typ,name,x,y,props=None,period='0 sec',comments=''):
    matches=[t for t in types if t['type'].split('.')[-1]==typ and t['bundle']['version']=='1.28.1'] 
    if not matches: raise RuntimeError('Missing NiFi 1.28.1 processor: '+typ)
    t=matches[0] 
    ent=req('POST',base+'/processors',{'revision':rev(),'component':{'type':t['type'],'bundle':t['bundle'],'name':name,'position':{'x':x,'y':y}}})
    c=ent['component']; ds=c['config']['descriptors']; settings={} 
    for label,val in (props or {}).items():
        found=next((k for k,d in ds.items() if label in (k,d.get('name'),d.get('displayName'))),None)
        if found is None and not any(d.get('dynamic') for d in ds.values()) and typ not in ('InvokeHTTP','EvaluateJsonPath','RouteOnAttribute'):
            raise RuntimeError(f'{typ}: unknown property {label}') 
        if found: 
            for av in ds[found].get('allowableValues') or []: 
                item=av.get('allowableValue',av)
                if val == item.get('displayName'):
                    val=item['value']; break
        settings[found or label]=val
    cfg={'properties':settings,'schedulingStrategy':'TIMER_DRIVEN','schedulingPeriod':period,'comments':comments,'concurrentlySchedulableTaskCount':1}
    ent=req('PUT','/processors/'+c['id'],{'revision':rev(ent['revision']['version']),'component':{'id':c['id'],'config':cfg}})
    nodes[key]=ent['id']; print(name,ent['id'],flush=True)
# GetFile reads an actual saved response placed in the inbox; keep it STOPPED during live runs.
processor('live','InvokeHTTP','01 LIVE | TfL every 30 seconds',0,0,{'HTTP Method':'GET','HTTP URL':'https://api.tfl.gov.uk/Line/victoria/Arrivals','User-Agent':'University-TubeArrivals-Project19/1.0','Accept':'application/json'},'30 sec','Use only one input at a time. Powered by TfL Open Data.')
processor('file','GetFile','02 FALLBACK | saved API response',520,0,{'Input Directory':a.inbox,'Keep Source File':'false','File Filter':r'.*\.json'},'1 sec','STOP during live mode. Copy saved response into inbox; GetFile consumes that copy only.') 
processor('split','SplitJson','03 Split array into predictions',260,220,{'JsonPath Expression':'$[*]'})
processor('validate','ValidateJson','04 Validate types and calendar',260,430,{'Schema Access Strategy':'JSON Schema Property','JSON Schema Version':'Draft 7','JSON Schema':SCHEMA},comments='Inline schema, required fields, numeric whole-second ETA, real UTC date. Invalid records go to DROPPED.') 
processor('extract','EvaluateJsonPath','05 Extract required fields',260,640,{'Destination':'flowfile-attribute','Return Type':'scalar','stationName':'$.stationName','lineName':'$.lineName','timeToStation':'$.timeToStation','timestamp':'$.timestamp'})   
rule="${timeToStation:toDecimal():ge(0):and(${timeToStation:toDecimal():le(120)})}" 
processor('filter','RouteOnAttribute','06 Keep imminent valid predictions',260,850,{'Routing Strategy':'Route to Property name','kept':rule},comments='Threshold 0–120 inclusive. Schema validates types, station, line and timestamp. No deduplication.') 
processor('project','JoltTransformJSON','07 Project only four required fields',0,1060,{'Jolt Transformation DSL':'jolt-transform-shift','Pretty Print':'false','Jolt Specification':json.dumps({k:k for k in ('stationName','lineName','timeToStation','timestamp')})},comments='Keep only required public fields; one object per FlowFile.') 
processor('pub','PublishKafka_2_6','08 Publish one JSON per message',0,1270,{'Kafka Brokers':a.broker,'Topic Name':'tube-arrivals','Delivery Guarantee':'1','Use Transactions':'false','Security Protocol':'PLAINTEXT','Failure Strategy':'Rollback'},comments='Single broker, acks=1, transactions disabled. Retry failed delivery; duplicates possible. No demarcator.') 
processor('drop','LogAttribute','09 DROPPED | filter counts',620,1060,{'Log Level':'info','Log Payload':'false'},comments='In count shows rejected records. Do not publish.')
processor('sent','LogAttribute','10 KEPT | Kafka acknowledged',0,1480,{'Log Level':'info','Log Payload':'false'})
processor('err','LogAttribute','11 ERRORS | investigate',1120,640,{'Log Level':'error','Log Payload':'false'})
links=[('live','response','split'),('file','success','split'),('split','split','validate'),('split','failure','err'),('validate','valid','extract'),('validate','invalid','drop'),('validate','failure','err'),('extract','matched','filter'),('extract','unmatched','err'),('extract','failure','err'),('filter','kept','project'),('filter','unmatched','drop'),('project','success','pub'),('project','failure','err'),('pub','success','sent'),('pub','failure','err'),('live','failure','err'),('live','retry','err'),('live','no retry','err')]
# Resolve case exactly as exposed by installed processors (InvokeHTTP uses title case).
links=[(src,next(r['name'] for r in req('GET','/processors/'+nodes[src])['component']['relationships'] if r['name'].lower()==rel.lower()),dst) for src,rel,dst in links]
for src,rel,dst in links:
    req('POST',base+'/connections',{'revision':rev(),'component':{'name':rel,'source':{'id':nodes[src],'groupId':pg,'type':'PROCESSOR'},'destination':{'id':nodes[dst],'groupId':pg,'type':'PROCESSOR'},'selectedRelationships':[rel],'backPressureObjectThreshold':1000,'backPressureDataSizeThreshold':'100 MB','flowFileExpiration':'0 sec'}})
# Terminate only unused relationships (original successful HTTP request / split original / log success).
for k,pid in nodes.items(): 
    ent=req('GET','/processors/'+pid); rels=ent['component']['relationships']; wired={r for s,r,d in links if s==k}; unused=[r['name'] for r in rels if r['name'] not in wired] 
    req('PUT','/processors/'+pid,{'revision':rev(ent['revision']['version']),'component':{'id':pid,'config':{'autoTerminatedRelationships':unused}}}) 
import time 
for attempt in range(15): 
    statuses={k:req('GET','/processors/'+pid)['component'] for k,pid in nodes.items()}   
    if all(c.get('validationStatus') != 'VALIDATING' for c in statuses.values()): break   
    time.sleep(1)  
for k,c in statuses.items(): print(k,c.get('validationStatus'),c.get('validationErrors',[]))  
if any(c.get('validationStatus') != 'VALID' for c in statuses.values()):  
    raise SystemExit('STOP: processor validation not confirmed. Inspect group and fix before export/start.') 
pathlib.Path(a.output).write_bytes(req('GET',base+'/download?includeReferencedServices=true',raw=True)) 
print('Exported:',a.output,'| group:',pg,'| all processors remain stopped; follow README.')  
