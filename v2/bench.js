const {post,fs}=require('./common'),redis=require('./redis'),assert=require('node:assert/strict')
const {execFileSync}=require('node:child_process')
const sleep=ms=>new Promise(r=>setTimeout(r,ms))
const stats=async()=>await(await fetch('http://127.0.0.1:18600/stats')).json()
const count=async()=>Number((await redis('INFO','commandstats')).match(/cmdstat_hget:calls=(\d+)/)?.[1]||0)
;(async()=>{
 const results=[]
 let base
 const v=+(process.argv[2]||1),seconds=+(process.argv[3]||10)
 assert.equal((await post(0,'/version',{v})).status,200)
 await sleep(900)
 for(const mode of ['A','B','C']){
 const prior=await count()
 assert.equal((await post(0,'/start',{seconds,mode})).status,200)
 let state
 do{await sleep(300);state=await stats()}while(state.busy)
 const s=state.stats,hget=(await count())-prior
 console.log(s,hget)
 assert.equal(s.state,'finished')
 const file=s.run+'.json'
 const audit=execFileSync(process.execPath,['verify.js',file],{encoding:'utf8'})
 const {ledger}=JSON.parse(fs.readFileSync('data/'+file))
 const values=ledger.map(([i,eid,reading,sn,p,decision,expected,ver,digest])=>[+eid.split('-').at(-1),i,reading,p,decision,ver,digest]).sort((a,b)=>a[0]-b[0])
 if(!base)base=values
 else assert.deepEqual(values,base)
 assert.equal(s.ack,seconds*4000)
 assert.equal(hget,mode==='B'?s.sent+288:0)
 assert.equal(s.reads[mode],s.sent)
 results.push({...s,hget,audit})
 }
 fs.writeFileSync('results-v'+v+'-'+Date.now()+'.json',JSON.stringify(results,null,2))
 process.exit()
})().catch(e=>{console.error(String(e).slice(0,1200));process.exit(1)})
