const {serve,db,fs}=require('./net'),{engine,envelope}=require('./inbox')
const {fork}=require('node:child_process'),{DatabaseSync}=require('node:sqlite')
const demo=db('workbench'),box=engine(demo)
let child,state={state:'idle'},history=[]
function load(){
 const files=fs.readdirSync('data').filter(x=>/^[a-f0-9-]{36}$/.test(x)).map(x=>'data/'+x+'/summary.json').filter(f=>fs.existsSync(f))
 history=files.sort((a,b)=>fs.statSync(b).mtimeMs-fs.statSync(a).mtimeMs).slice(0,24).map(f=>JSON.parse(fs.readFileSync(f)))
}
load();state=history[0]||state
const read=(d,id)=>({row:d.prepare('select * from inbox where id=?').get(id),
 upstream:d.prepare('select parent as id,ok from dep where child=?').all(id),
 downstream:d.prepare('select child as id,ok from dep where parent=?').all(id)})
function snapshot(){
 return {items:demo.prepare('select id,entity,v,status,leftN,reason,received,finished from inbox order by id').all(),
 deps:demo.prepare('select * from dep').all(),applied:demo.prepare('select * from progress').all(),
 errors:demo.prepare('select id,kind from issue order by rowid desc limit 10').all()}
}
function simulate({action,id}){
 let receipt
 if(action==='reset')demo.exec("begin immediate;delete from inbox;delete from progress;delete from dep;delete from issue;delete from applied;update counters set n=0;commit")
 else if(action==='apply')box.drain()
 else if(action==='step')box.drain(1)
 else if(action==='repair')box.repair()
 else if(action==='cycle')receipt=box.accept([envelope(31,'X',1,[32]),envelope(32,'Y',1,[31])])
 else if(action==='send'&&Number.isInteger(id)&&id>0&&id<=6)
 receipt=box.accept([envelope(id,'M001',id,[],{step:id},1,id,id===1?null:id-1)])
 else if(action==='kit'&&[11,12,13,14].includes(id))
 receipt=box.accept([envelope(id,'E'+(id-10),1,id===14?[11,12,13]:[],{part:['转子','定子','轴承','总装'][id-11]})])
 else if(action==='conflict')receipt=box.accept([envelope(1,'M001',1,[],{step:1}),envelope(1,'M001',1,[],{step:999})])
 else if(action!=='view')throw new SyntaxError('action')
 return {...snapshot(),receipt}
}
serve(0,(path,b,reply,res)=>{
 if(path==='GET /'){res.writeHead(200,{'Content-Type':'text/html;charset=utf-8'});return res.end(fs.readFileSync('index.html'))}
 if(path==='GET /stats')return reply(200,{...state,busy:!!child,history:history.map(x=>({profile:x.variant,run:x.run,n:x.n,syncMs:x.syncMs,events:x.audit.applied}))})
 if(path==='GET /replay')return reply(200,fs.existsSync('results/replay.json')?JSON.parse(fs.readFileSync('results/replay.json')):[])
 if(path==='GET /bench')return reply(200,fs.existsSync('results/assembly.json')?JSON.parse(fs.readFileSync('results/assembly.json')):[])
 if(path==='POST /demo')return reply(200,simulate(b))
 if(path==='POST /inspect'){
 const selected=history.find(x=>x.run===b.run)||state
 if(selected.run!==b.run||!selected.run||!Number.isSafeInteger(b.id)||b.id<1)return reply(400,{})
 const file='data/'+selected.run+'/hub.db'
 if(!fs.existsSync(file))return reply(409,{})
 const d=new DatabaseSync(file,{readOnly:true})
 try{
 d.exec('pragma busy_timeout=500')
 if(!d.prepare("select 1 from sqlite_master where name='inbox'").get())return reply(409,{})
 const rows=d.prepare("select id,entity,v,status,leftN,received,finished from inbox where id>=? order by id limit 15").all(b.id)
 const info=read(d,b.id)
 if(info.row&&d.prepare("select 1 from sqlite_master where name='event_store'").get()){
 info.row.body=d.prepare('select body from event_store where id=?').get(b.id)?.body
 info.row.source='event_store'
 }
 return reply(200,{...info,rows,checkpoints:d.prepare('select * from checkpoint').all(),gaps:d.prepare('select * from gap limit 25').all()})
 }finally{d.close()}
 }
 if(path==='POST /start'){
 if(child||!/^[A-J]$/.test(b.profile??'E')||![100,10000,100000].includes(b.n))return reply(409,{})
 state={state:'starting'}
 child=fork('run.js',[b.n,b.profile??'E',b.fault?'fault':'normal','G',b.n===100000&&b.paced?'paced':b.burst?'burst':'standard'])
 child.on('message',m=>state=m)
 child.on('exit',code=>{child=null;if(code&&state.state!=='stopped')state.state='error';load()})
 return reply(200,{})
 }
 if(path==='POST /action'&&child?.connected&&state.run===b.run&&['stop','offline','online','pauseHub','resumeHub','dropAck','restart','pause','resume','wrong','duplicate','loss'].includes(b.action)){
 child.send(b.action);return reply(200,{})
 }
 if(path==='POST /shutdown'&&!child){reply(200,{});return setTimeout(()=>process.exit(),100)}
 reply(409,{})
})
