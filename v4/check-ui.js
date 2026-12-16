const vm=require('node:vm'),base='http://127.0.0.1:18800',assert=require('node:assert/strict')
;(async()=>{
 const html=await(await fetch(base)).text(),nodes={}
 const ctx={document:{getElementById:id=>{assert(html.includes('id="'+id+'"'));return nodes[id]??={}}},fetch:url=>fetch(base+url),setInterval(){}}
 vm.runInNewContext(html.split('<script>')[1].split('</script>')[0],ctx)
 await ctx.refresh()
 console.log(nodes.phase.textContent,nodes.network.textContent,nodes.timing.innerHTML,nodes.note.textContent)
 assert.match(nodes.sync.innerHTML,/积压峰值/)
})()
