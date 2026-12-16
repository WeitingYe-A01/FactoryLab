const {createHmac}=require('node:crypto')
const sign=(event,key)=>createHmac('sha256',key).update(JSON.stringify(event)).digest('hex')
const raw=sn=>12345100+(sn*7919%50001)-25000
module.exports={sign,raw}
