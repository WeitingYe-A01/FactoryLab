const {post}=require('./common')
post(0,'/shutdown',{}).then(r=>{
 if(r.status===200)console.log('FactoryLab shutdown requested')
 else {console.error('FactoryLab unavailable');process.exitCode=1}
})
