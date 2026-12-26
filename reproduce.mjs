import assert from 'node:assert/strict';
import { randomUUID } from 'node:crypto';
import { performance } from 'node:perf_hooks';
import { Agent } from '@mastra/core/agent';
import { Mastra } from '@mastra/core';
import { Memory } from '@mastra/memory';
import { PostgresStoreVNext } from '@mastra/pg';
import { RedisStreamsPubSub } from '@mastra/redis-streams';
import { RedisServerCache } from '@mastra/redis';
import { Redis } from 'ioredis';

const mode = process.argv[2] || 'cancel';
assert.ok(['success','cancel'].includes(mode));
const id = randomUUID(), prefix = 'repro:' + id;
const store = new PostgresStoreVNext({id:'repro-storage',connectionString:process.env.PG_URL,max:10,pipeline:true,observability:{connectionString:process.env.PG_URL,max:10,schemaName:"telemetry"}});
const redis = new Redis(process.env.REDIS_URL,{lazyConnect:true});
await redis.connect();
const memory = new Memory({storage:store});
let closed = false, shutdownAt, shutdownResolved;
const counts = {statusRejectedAfterClose:0,lookupRejectedAfterClose:0};
const entered = Promise.withResolvers(), release = Promise.withResolvers();
const model = {
 specificationVersion:'v3',provider:'fixture',modelId:'fixture',supportedUrls:{},
 async doGenerate(){throw Error('stream only')},
 async doStream(){
   entered.resolve();
   await release.promise;
   return {stream:ReadableStream.from([
    {type:'stream-start',warnings:[]},
    {type:'text-start',id:'t'},
    {type:'text-delta',id:'t',delta:'fixture answer'},
    {type:'text-end',id:'t'},
    {type:'finish',finishReason:{unified:'stop',raw:'stop'},usage:{inputTokens:{total:1,noCache:1,cacheRead:0,cacheWrite:0},outputTokens:{total:1,text:1,reasoning:0}}}
   ])};
 }
};
const agent = new Agent({id:'repro',name:'Repro',instructions:'Reply',model,memory,durable:{executionEngine:'evented',storageVersion:2}});
const mastra = new Mastra({storage:store,agents:{repro:agent},pubsub:new RedisStreamsPubSub({url:process.env.REDIS_URL,keyPrefix:prefix}),cache:new RedisServerCache({client:redis},{keyPrefix:prefix+':cache:'}),logger:false});
await mastra.startWorkers();
const workflows = await store.getStore('workflows');
const close = store.close.bind(store);
store.close = async (...args) => {const result=await close(...args);closed=true;console.log('STORAGE_CLOSED',Math.round(performance.now()-(shutdownAt||performance.now())));return result;};
for (const [method,key] of [['loadWorkflowRunStatus','statusRejectedAfterClose'],['getWorkflowRunById','lookupRejectedAfterClose']]){
 const original=workflows[method].bind(workflows);
 workflows[method]=async (...args)=>{try{return await original(...args)}catch(e){if(closed)counts[key]++;throw e}};
}
const target = {threadId:id,resourceId:id};
await memory.createThread(target);
const watch=await agent.subscribeToThread({...target,withRunStatus:true});
const end=Promise.withResolvers();
void (async()=>{for await(const chunk of watch.stream){if(chunk.type==='thread-run-status'&&['success','failed','aborted','canceled'].includes(chunk.payload.status)){end.resolve({runId:chunk.runId,status:chunk.payload.status});return}}})().catch(end.reject);
const receipt=agent.sendSignal({type:'user',contents:'Hello'},{...target,ifIdle:{streamOptions:{}}});
const accepted=await receipt.accepted;
assert.equal(accepted.action,'wake');
await entered.promise;
console.log('RUN_ENTERED',accepted.runId);
if(mode==='cancel')console.log('ABORT_CALL',agent.abortThreadStream({...target,clearPendingSignals:true}));
release.resolve();
const terminal=await end.promise;
console.log('NATIVE_TERMINAL',JSON.stringify(terminal));
assert.equal(terminal.runId,accepted.runId);
assert.equal(terminal.status,mode==='cancel'?'aborted':'success');
watch.unsubscribe();
shutdownAt=performance.now();
const cpuStart=process.cpuUsage();
process.on('beforeExit',()=>console.log('NATURAL_EXIT',JSON.stringify({mode,elapsedMs:Math.round(performance.now()-shutdownAt),shutdownResolvedMs:shutdownResolved,closed,...counts,cpuMs:Math.round((process.cpuUsage(cpuStart).user+process.cpuUsage(cpuStart).system)/1000)})));
await mastra.shutdown({drain:'step',drainTimeout:1000});
shutdownResolved=Math.round(performance.now()-shutdownAt);
redis.disconnect();
console.log('SHUTDOWN_RESOLVED',shutdownResolved);
