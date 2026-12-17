const http=require('node:http'),fs=require('node:fs'),{DatabaseSync}=require('node:sqlite')
if(require('node:worker_threads').isMainThread)process.chdir(__dirname)
fs.mkdirSync('data',{recursive:true})
const host='127.0.0.1', port=i=>19600+i
function db(name){
 const d=new DatabaseSync('data/'+name+'.db')
 d.exec('PRAGMA busy_timeout=5000; PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL')
 if(d.prepare('pragma journal_mode').get().journal_mode!=='wal'||d.prepare('pragma synchronous').get().synchronous!==2) throw Error('SQLite config')
 return d
}
function tx(d,fn){
 d.exec('BEGIN IMMEDIATE')
 try{const result=fn();d.exec('COMMIT');return result}catch(e){d.exec('ROLLBACK');throw e}
}
function serve(i,route){
 const s=http.createServer((req,res)=>{
 const reply=(status,obj)=>{if(!res.writableEnded){res.writeHead(status,{'Content-Type':'application/json'});res.end(JSON.stringify(obj))}}
 if(req.headers.host!==host+':'+port(i)||req.headers.origin&&req.headers.origin!=='http://'+req.headers.host)return reply(403,{})
 if(req.method==='POST'&&req.headers['content-type']!=='application/json')return reply(415,{})
 const limit=2097152;req.setEncoding('utf8');let raw=''
 req.on('error',()=>{})
 req.on('data',b=>{if(raw.length<=limit) raw+=b})
 req.on('end',async()=>{
 try{if(raw.length>limit)return reply(413,{})
 await route(req.method+' '+req.url,raw?JSON.parse(raw):{},reply,res)}
 catch(e){if(!(e instanceof SyntaxError))console.error(e);reply(e instanceof SyntaxError?400:500,{})}
 })
 })
 s.listen(port(i),host)
 return s
}
const agent=new http.Agent({keepAlive:true,maxSockets:128,scheduling:'fifo'})
function post(i,path,b){
 return new Promise(resolve=>{
 const r=http.request({host,port:port(i),method:'POST',path,agent,headers:{'Content-Type':'application/json'}},res=>{
 let buf='';res.on('data',c=>buf+=c);res.on('error',()=>resolve({}))
 res.on('end',()=>{try{resolve({status:res.statusCode,...JSON.parse(buf)})}catch{resolve({})}})
 })
 r.on('error',()=>resolve({}));r.setTimeout(4000,()=>r.destroy());r.end(JSON.stringify(b))
 })
}
module.exports={db,tx,serve,post,fs}
