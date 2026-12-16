const vm=require('node:vm'),assert=require('node:assert/strict')
const base='http://127.0.0.1:18400'
const pause=ms=>new Promise(resolve=>setTimeout(resolve,ms))
;(async()=>{
 const html=await(await fetch(base)).text()
 const elements={}
 const context={document:{getElementById:id=>{assert(html.includes('id="'+id+'"'));return elements[id]??={value:15,setAttribute(){}}}},fetch:(url,opt)=>fetch(base+url,opt),setInterval(){}}
 vm.runInNewContext(html.split('<script>')[1].split('</script>')[0],context)
 await pause(300);assert.equal(elements.go.disabled,false)
 await elements.go.onclick();await pause(1500);await context.refresh()
 assert.equal(elements.stop.disabled,false);assert.match(elements.lines.innerHTML,/产线 03/)
 await elements.stop.onclick();await pause(1000);await context.refresh()
 console.log(elements.phase.textContent,elements.status.textContent,elements.rate.textContent)
 assert.equal(elements.phase.textContent,'已停止')
})()
