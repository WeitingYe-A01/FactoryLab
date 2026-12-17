const {fs,serve}=require('./net'),{fork}=require('node:child_process'),{DatabaseSync}=require('node:sqlite')
const trace=require('./trace'),{recall,bad}=require('./recall')
let worker,state={},history=[]
function refresh(){
 const files=fs.readdirSync('data').filter(x=>/^[0-9a-f-]{36}$/.test(x)).map(x=>'data/'+x+'/summary.json').filter(x=>fs.existsSync(x))
 history=files.sort((a,b)=>fs.statSync(b).mtimeMs-fs.statSync(a).mtimeMs).slice(0,20).map(x=>JSON.parse(fs.readFileSync(x)))
}
refresh()
state=history[0]||{state:'idle'}
const actions=['offline','online','restart','ack','duplicate','device','pause','resume','release','freeze','loss','wrong','stop']
serve(0,(path,b,reply,res)=>{
 if(path==='GET /'){res.writeHead(200,{'content-type':'text/html;charset=utf-8'});return res.end(fs.readFileSync('index.html'))}
 if(path==='GET /stats')return reply(200,{...state,busy:!!worker,history:history.map(({run,n,mode,syncMs,load,audit})=>({run,n,mode,syncMs,rps:load.rps,history:audit.history}))})
 if(path==='POST /start'){
 if(worker||![100,10000,100000].includes(b.n)||!['A','B','C'].includes(b.mode)||!['normal','manual','fault'].includes(b.profile)||b.profile==='manual'&&b.n!==100)return reply(409,{})
 state={state:'starting'}
 worker=fork('run.js',[b.n,b.mode,b.profile])
 worker.on('message',x=>state=x)
 worker.on('exit',code=>{worker=null;if(code&&state.state!=='stopped')state.state='error';refresh()})
 return reply(200,{})
 }
 if(path==='POST /action'&&worker&&b.run===state.run){
 if(b.action==='approve'&&state.manual&&state.edges[4]?.review&&typeof b.reason==='string'&&b.reason.trim()&&b.reason.length<=80)worker.send({action:'approve',reason:b.reason,i:5})
 else if(actions.includes(b.action))worker.send(b.action)
 else return reply(409,{})
 return reply(200,{})
 }
 if(path==='POST /shutdown'&&!worker){reply(200,{});return setTimeout(()=>process.exit(),150)}
 const selected=history.find(x=>x.run===b.run)
 if(path==='POST /inspect'&&selected&&Number.isInteger(b.i)&&b.i>=1&&b.i<=selected.n){
 const d=new DatabaseSync('data/'+selected.run+'/hub.db',{readOnly:true})
 try{
 const a=trace(d),detail=a.detail(b.i),full=!!d.prepare("select 1 from sqlite_master where name='dispatch'").get()
 const reverse=Number.isInteger(b.part)?a.reverse(b.part):[]
 const at=Number.isSafeInteger(b.at)?a.tree(b.i,b.at):null
 return reply(200,{...detail,reverse,at,recall:recall(d,bad,full),audit:selected.audit})
 }finally{d.close()}
 }
 reply(409,{})
})
