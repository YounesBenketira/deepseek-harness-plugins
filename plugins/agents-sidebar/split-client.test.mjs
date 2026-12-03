import {test} from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import vm from 'node:vm';
const {createAgentSplit: create, AgentSplitChat} = vm.runInNewContext(readFileSync(new URL('split.cjsfrag',import.meta.url),'utf8')+'\n({createAgentSplit, AgentSplitChat})');
const flush = () => new Promise(resolve => setImmediate(resolve));
function fixture() {
 const refs=[], effects=[], observers=new Set(), listObservers=new Set(); let panel=null, mainId='a';
 const inputs = new Map(), timers = new Map(), visibility = new Set(); let now = 0, next = 0;
 const emptyInput = () => ({phase:'plain',draft:'',attachmentIds:[],occurrences:[],queue:[]});
 const env={document:{hidden:false,addEventListener(_,fn){visibility.add(fn);},removeEventListener(_,fn){visibility.delete(fn);}},setTimeout(fn,ms){const id=++next;timers.set(id,{at:now+ms,fn});return id;},clearTimeout(id){timers.delete(id);}};
 function advance(ms) { now+=ms; for (const [id,t] of [...timers]) if (t.at<=now && timers.delete(id)) t.fn(); }
 function hidden(value) {env.document.hidden=value; for(const fn of visibility)fn();}
 const summaries = () => Object.fromEntries(['a','b','c','d','e','f','g'].map(id=>[id,{id,title:id==='a'?'First agent':id,retainedBy:{mainView:mainId===id?1:0}}]));
 const notifyList = () => { for (const fn of listObservers) fn(); };
 const ctx={
  conversation:{input:{for:({id})=>({state:{getSnapshot:()=>inputs.has(id)?inputs.get(id):emptyInput()}})}},
  sessions:{list:{getSnapshot:()=>({byId:summaries()}),subscribe(fn){listObservers.add(fn);return()=>listObservers.delete(fn);}},retain:(target,options)=>{const ref={target,binding:{ctx:{id:typeof target==='string'?target:target.childSessionId}},options,released:0,release(){this.released++;}};refs.push(ref);return ref;}},
  sidebarRight:{mounted:{getSnapshot:()=>panel===null?mainId:undefined}},
  layout:{selectPanel(id){if(panel===id)return;panel=id;for(const fn of observers)fn();},panelInfo:{getSnapshot:()=>({activePanelId:panel}),subscribe(fn){observers.add(fn);return()=>observers.delete(fn);}}},
  uiWorkspace:{openSession(target){
   ctx.opened=target;
   // Main-view release/retain can notify in the same synchronous transaction.
   // List observers must defer reading until the final selection has settled.
   mainId=null;notifyList();mainId=typeof target==='string'?target:target.childSessionId;notifyList();
   ctx.layout.selectPanel(null);
  }},
  effect(fn){effects.push(fn());}
 };
 return {ctx,refs,effects,observers,listObservers,inputs,emptyInput,timers,visibility,advance,hidden,split:create(ctx,env),dispose(){effects.forEach(fn=>fn());}};
}
const agent=id=>({id,target:id,title:id});
const ids=split=>Array.from(split.getSnapshot().panes,p=>p.id);
const assertReleased=(refs,count)=>assert.ok(refs.every(r=>r.released===count));
function assertRestored(split,panes,id) {
 assert.strictEqual(split.getSnapshot().panes,panes);
 panes.forEach((pane,index)=>assert.strictEqual(split.getSnapshot().panes[index],pane));
 assert.equal(split.selectedId(),id);
}
test('merge retains original and new chats without changing main selection; duplicates focus',()=>{
 const {split,ctx,refs}=fixture();split.merge(agent('b'));
 assert.equal(split.getSnapshot().panes.length,2);assert.equal(split.selectedId(),'b');
 assert.equal(ctx.sessions.list.getSnapshot().byId.a.retainedBy.mainView,1);
 assert.ok(refs.every(r=>r.options.source==='localAgentsSplit'));
 split.merge(agent('a'));assert.equal(refs.length,2);assert.equal(split.selectedId(),'a');
 split.merge(agent('c'));assert.equal(split.getSnapshot().panes.length,3);
 split.close('a');assert.equal(refs[0].released,1);assert.equal(split.getSnapshot().panes.length,2);
});
test('close final split returns survivor and releases each reference exactly once',async()=>{
 const {split,ctx,refs,dispose}=fixture();split.merge(agent('b'));split.close('b');await flush();
 assert.equal(ctx.opened,'a');assert.equal(split.getSnapshot().panes.length,0);
 assertReleased(refs,1);dispose();assertReleased(refs,1);
});
test('non-chat navigation hides but preserves the split; reopening returns to it and disposal releases it',()=>{
 const {split,ctx,refs,dispose}=fixture();split.merge(agent('b'));const panes=split.getSnapshot().panes;ctx.layout.selectPanel('settings');
 assert.strictEqual(split.getSnapshot().panes,panes);assertReleased(refs,0);
 split.open(agent('b'));assert.equal(ctx.layout.panelInfo.getSnapshot().activePanelId,'local-agent-split');assertRestored(split,panes,'b');
 dispose();assertReleased(refs,1);
});
for (const path of ['Agents','native']) for (const member of ['a','b']) {
 test(`${path} navigation A+B -> C standalone -> ${member.toUpperCase()} restores the saved panes and focus`,async()=>{
  const {split,ctx,refs,dispose}=fixture();split.merge(agent('b'));const panes=split.getSnapshot().panes;
  const open=id=>path==='Agents'?split.open(agent(id)):ctx.uiWorkspace.openSession(id);
  open('c');await flush();
  assert.deepEqual(ids(split),[]);assert.equal(split.selectedId(),'c');assert.equal(ctx.layout.panelInfo.getSnapshot().activePanelId,null);assertReleased(refs,0);
  // Panel is already null: native restoration must come from sessions.list.
  let panelNotifications=0;const off=ctx.layout.panelInfo.subscribe(()=>panelNotifications++);
  open(member);
  if(path==='native') {assert.equal(panelNotifications,0);assert.deepEqual(ids(split),[]);}
  await flush();off();
  assertRestored(split,panes,member);assert.equal(ctx.layout.panelInfo.getSnapshot().activePanelId,'local-agent-split');assert.equal(refs.length,2);assertReleased(refs,0);
  dispose();assertReleased(refs,1);
 });
}
test('already-null native selection settles synchronously and only the final list selection restores a group',async()=>{
 const {split,ctx,refs}=fixture();split.merge(agent('b'));const panes=split.getSnapshot().panes;
 ctx.uiWorkspace.openSession('c');await flush();
 ctx.uiWorkspace.openSession('a');ctx.uiWorkspace.openSession('d');await flush();
 assert.deepEqual(ids(split),[]);assert.equal(split.selectedId(),'d');assertReleased(refs,0);
 ctx.uiWorkspace.openSession('b');await flush();assertRestored(split,panes,'b');assert.equal(refs.length,2);
});
for(const action of ['close','solo']) {
 test(`${action} dissolves only the current group while a separate saved group survives`,async()=>{
  const {split,ctx,refs,dispose}=fixture();split.merge(agent('b'));const ab=split.getSnapshot().panes;
  split.open(agent('c'));await flush();split.merge(agent('d'));const cd=split.getSnapshot().panes;
  assert.equal(refs.length,4);assert.equal(new Set(refs.map(r=>r.target)).size,4);assertReleased(refs,0);
  split.open(agent('a'));assertRestored(split,ab,'a');split.open(agent('d'));assertRestored(split,cd,'d');
  split[action]('d');await flush();
  assert.deepEqual(ids(split),[]);assert.equal(ctx.opened,action==='close'?'c':'d');
  assertReleased(refs.slice(0,2),0);assertReleased(refs.slice(2),1);
  split.open(agent('c'));await flush();assert.deepEqual(ids(split),[]);
  split.open(agent('b'));assertRestored(split,ab,'b');assert.equal(refs.length,4);
  dispose();assertReleased(refs,1);
 });
}
test('rejected four-way merge preserves both complete groups and all pane identities',async()=>{
 const {split,refs,dispose}=fixture();split.merge(agent('b'));const ab=split.getSnapshot().panes;
 split.open(agent('c'));await flush();split.merge(agent('d'));const cd=split.getSnapshot().panes;
 split.merge(agent('a'));assertRestored(split,cd,'d');assert.match(split.getSnapshot().error,/up to 3 chats/);assert.equal(refs.length,4);assertReleased(refs,0);
 split.open(agent('b'));assertRestored(split,ab,'b');split.merge(agent('c'));
 assertRestored(split,ab,'b');assert.match(split.getSnapshot().error,/up to 3 chats/);
 split.open(agent('c'));assertRestored(split,cd,'c');assert.equal(refs.length,4);
 dispose();assertReleased(refs,1);
});
test('explicit merge from standalone combines the complete target group without duplicate references',async()=>{
 const {split,refs,dispose}=fixture();split.merge(agent('b'));const ab=split.getSnapshot().panes;
 split.open(agent('c'));await flush();split.merge(agent('b'));
 assert.deepEqual(ids(split),['c','a','b']);assert.strictEqual(split.getSnapshot().panes[1],ab[0]);assert.strictEqual(split.getSnapshot().panes[2],ab[1]);
 const combined=split.getSnapshot().panes;assert.equal(refs.length,3);assert.equal(new Set(refs.map(r=>r.target)).size,3);
 split.open(agent('d'));await flush();split.open(agent('a'));assertRestored(split,combined,'a');
 dispose();assertReleased(refs,1);
});
test('retain failure rolls back new references without destroying saved group membership',async()=>{
 const {split,ctx,refs,dispose}=fixture();split.merge(agent('b'));const ab=split.getSnapshot().panes;
 split.open(agent('c'));await flush();split.merge(agent('d'));const cd=split.getSnapshot().panes;
 split.open(agent('e'));await flush();const retain=ctx.sessions.retain;
 ctx.sessions.retain=(target,options)=>{if(target==='f')throw Error('not available');return retain(target,options);};
 split.merge(agent('f'));assert.deepEqual(ids(split),[]);assert.equal(split.selectedId(),'e');assert.match(split.getSnapshot().error,/not available/);
 assert.equal(refs.length,5);assertReleased(refs.slice(0,4),0);assert.equal(refs[4].target,'e');assert.equal(refs[4].released,1);
 // Failure adding a standalone chat to an existing group preserves that group too.
 split.open(agent('a'));split.merge(agent('f'));assertRestored(split,ab,'a');assert.match(split.getSnapshot().error,/not available/);
 split.open(agent('d'));assertRestored(split,cd,'d');split.open(agent('b'));assertRestored(split,ab,'b');
 dispose();assertReleased(refs,1);
});
test('disposal releases visible and hidden groups exactly once and a queued navigation callback is harmless',async()=>{
 const {split,ctx,refs,dispose,observers,listObservers}=fixture();split.merge(agent('b'));
 split.open(agent('c'));await flush();split.merge(agent('d'));
 // Schedule list processing while a group is visible, then dispose before its microtask.
 ctx.uiWorkspace.openSession('a');dispose();const snapshot=split.getSnapshot();
 assert.deepEqual(ids(split),[]);assertReleased(refs,1);assert.equal(observers.size,0);assert.equal(listObservers.size,0);
 await flush();assert.strictEqual(split.getSnapshot(),snapshot);assertReleased(refs,1);
 ctx.uiWorkspace.openSession('b');await flush();assert.strictEqual(split.getSnapshot(),snapshot);assertReleased(refs,1);
});
test('a minute offscreen drops clean group leases, not its pairing; native navigation reacquires them',async()=>{
 const {split,refs,ctx,advance,dispose}=fixture();split.merge(agent('b'));split.open(agent('c'));await flush();
 advance(59_999);assertReleased(refs,0);advance(1);assertReleased(refs,1);assert.deepEqual(ids(split),[]);
 ctx.uiWorkspace.openSession('b');await flush();assert.deepEqual(ids(split),['a','b']);assert.equal(split.selectedId(),'b');
 assert.equal(refs.length,4);assertReleased(refs.slice(2),0);dispose();assertReleased(refs,1);
});
test('invisible groups stop accumulating live histories; rapidly revisiting a group stays warm',async()=>{
 const {split,refs,advance,dispose}=fixture();split.merge(agent('b'));split.open(agent('c'));await flush();advance(30_000);
 split.open(agent('b'));advance(65_000);assert.equal(refs.length,2);assertReleased(refs,0);
 split.open(agent('c'));split.merge(agent('d'));split.open(agent('e'));split.merge(agent('f'));advance(60_000);
 assertReleased(refs.slice(0,4),1);assertReleased(refs.slice(4),0);assert.deepEqual(ids(split),['e','f']);
 split.open(agent('d'));assert.deepEqual(ids(split),['c','d']);dispose();assertReleased(refs,1);
});
test('hidden tab parks its visible group only after unmount acknowledgement, then wakes once',()=>{
 const {split,refs,hidden,advance,timers,dispose,visibility}=fixture();split.merge(agent('b'));hidden(true);advance(60_000);
 const during=split.getSnapshot();assert.equal(during.sleeping,true);assertReleased(refs,0);
 split.finishSleep(during.panes);assertReleased(refs,1);assert.ok(split.getSnapshot().panes.every(p=>!p.reference));
 split.finishSleep(during.panes);hidden(false);assert.equal(split.getSnapshot().sleeping,false);assert.deepEqual(ids(split),['a','b']);assert.equal(split.selectedId(),'b');
 assert.equal(refs.length,4);hidden(true);dispose();assert.equal(visibility.size,0);assert.equal(timers.size,0);advance(120_000);assertReleased(refs,1);
});
test('quick unhide and late commits do not drop a displayed group',()=>{
 const {split,refs,advance,hidden,dispose}=fixture();split.merge(agent('b'));hidden(true);advance(59_000);hidden(false);advance(10_000);assertReleased(refs,0);
 hidden(true);advance(60_000);const pending=split.getSnapshot();hidden(false);split.finishSleep(pending.panes);assertReleased(refs,0);
 assert.equal(split.getSnapshot().sleeping,false);dispose();assertReleased(refs,1);
});
test('missing input, text, attachments, reference chips, queued or in-flight work keep the group warm',async()=>{
 for (const patch of [null,{draft:' '},{attachmentIds:['file']},{occurrences:[{}]},{queue:[{}]},{phase:'sending'},{claim:{}}]) {
  const {split,refs,inputs,emptyInput,advance,hidden,dispose}=fixture();split.merge(agent('b'));inputs.set('b',patch&&{...emptyInput(),...patch});
  hidden(true);advance(60_000);assert.equal(split.getSnapshot().sleeping,false);assertReleased(refs,0);
  hidden(false);split.open(agent('c'));await flush();advance(60_000);assertReleased(refs,0);dispose();assertReleased(refs,1);
 }
});
test('a draft appearing between suspend request and commit cancels parking',()=>{
 const {split,refs,advance,hidden,inputs,emptyInput,dispose}=fixture();split.merge(agent('b'));hidden(true);advance(60_000);
 inputs.set('a',{...emptyInput(),draft:'new draft'});split.finishSleep(split.getSnapshot().panes);
 assert.equal(split.getSnapshot().sleeping,false);assertReleased(refs,0);dispose();assertReleased(refs,1);
});
test('failed restore of a parked group rolls back partial acquisitions and can be retried',async()=>{
 const {split,refs,ctx,advance,dispose}=fixture();split.merge(agent('b'));split.open(agent('c'));await flush();advance(60_000);
 const retain=ctx.sessions.retain;ctx.sessions.retain=(t,o)=>{if(t==='b')throw Error('could not retain');return retain(t,o);};
 split.open(agent('b'));assert.equal(refs.length,3);assertReleased(refs,1);assert.match(split.getSnapshot().error,/could not retain/);
 ctx.sessions.retain=retain;split.open(agent('b'));assert.deepEqual(ids(split),['a','b']);assert.equal(split.getSnapshot().error,'');dispose();assertReleased(refs,1);
});
test('external agent and self merges are no-ops',()=>{
 const {split,refs}=fixture();split.merge(agent('a'));split.merge({...agent('b'),external:true});split.open({...agent('c'),external:true});assert.equal(refs.length,0);
});
test('split is bounded to three chats without retaining rejected sessions and recovers after close',()=>{
 const {split,refs}=fixture();split.merge(agent('b'));split.merge(agent('c'));split.merge(agent('d'));
 assert.equal(split.getSnapshot().panes.length,3);assert.equal(refs.length,3);
 assert.match(split.getSnapshot().error,/up to 3 chats/);
 split.merge(agent('a'));assert.equal(split.selectedId(),'a');assert.equal(refs.length,3);
 split.close('c');assert.equal(split.getSnapshot().error,'');assert.equal(refs[2].released,1);
 split.merge(agent('d'));assert.equal(split.getSnapshot().panes.length,3);assert.equal(refs.length,4);
 assert.equal(split.getSnapshot().error,'');
});
test('chat factory keeps its view component identity stable across session and conversation updates',()=>{
 let session={openState:'open',blank:false,running:true}, conversation={activeTargets:new Set(['one'])};
 const renders=[], selected=[];
 const props={useSession:fn=>{const value=fn(session);selected.push(value);return value;},useConversation:fn=>{const value=fn(conversation);selected.push(value);return value;},renderFactorySlot:(name,content,options)=>{renders.push({name,content,options});return content;}};
 AgentSplitChat(props);
 session={...session,revision:2};conversation={activeTargets:new Set(['two','three'])};AgentSplitChat(props);
 assert.strictEqual(renders[0].options.slots,renders[1].options.slots);
 assert.strictEqual(renders[0].options.slots.views,renders[1].options.slots.views);
 assert.ok(selected.every(value=>typeof value==='boolean'));
 assert.deepEqual(selected.slice(0,3),selected.slice(3));
 let view;
 renders[0].options.slots.views({renderSlot:(name,options)=>{view={name,options};}});
 assert.equal(view.name,'conversation.session');assert.equal(view.options.view,'chat');
 session={openState:'loading',blank:true,running:false};conversation={activeTargets:new Set()};AgentSplitChat(props);
 assert.equal(renders[2].content.phase,'settling');assert.equal(renders[2].content.hero,true);
 session={...session,openState:'open'};AgentSplitChat(props);assert.equal(renders[3].content.phase,'hero');
 conversation={activeTargets:new Set(['one'])};AgentSplitChat(props);assert.equal(renders[4].content.phase,'active');
 assert.strictEqual(renders[0].options.slots.views,renders[4].options.slots.views);
});
