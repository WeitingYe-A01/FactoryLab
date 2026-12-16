require('./common')
const redis=require('./redis'),{pack,open,key}=require('./rules')
;(async()=>{
 const path=require('node:path')
 const cfg=(await redis('INFO','server')).match(/^config_file:(.+)$/m)?.[1]?.trim()
 if(!cfg||path.normalize(cfg).toLowerCase()!==path.resolve('cache.conf').toLowerCase())throw Error('unknown cache instance')
 const d=open()
 for(const v of [1,2])for(const i of [1,2,3]){
 const p=pack(d,v,i),k=key(v,i,p.digest)
 for(const r of JSON.parse(p.body).rules){
 const body=JSON.stringify(r)
 await redis('HSETNX',k,r.point,body)
 if(await redis('HGET',k,r.point)!==body)throw Error('snapshot conflict')
 }
 console.log(v,i,await redis('HLEN',k),p.digest.slice(0,12))
 }
 process.exit(0)
})().catch(e=>{console.error(e);process.exit(1)})
