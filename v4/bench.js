const {post,fs}=require('./common'),assert=require('node:assert/strict')
;(async()=>{
 const results=[]
 for(const mode of ['deferred','normal','fault']){
 assert.equal((await post(0,'/start',{seconds:20,mode})).status,200)
 let s
 do{await new Promise(r=>setTimeout(r,400));s=await(await fetch('http://127.0.0.1:18800/stats')).json()}while(s.busy)
 console.log(mode,s.state,s.run,s.ack,s.center,s.audit)
 assert.equal(s.state,'finished')
 results.push(s)
 }
 fs.writeFileSync('comparison-'+Date.now()+'.json',JSON.stringify(results,null,2))
})()
