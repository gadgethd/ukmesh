import type { ApiContract } from './contracts.js';

type Schema = Record<string,unknown>;
const text = {type:'string'};
const flag = {type:'boolean'};
const count = {type:'integer',minimum:0};
const time = {type:'string',format:'date-time'};
const maybeTime = {type:['string','null'],format:'date-time'};
const id = {type:'string',format:'uuid'};
const username = {type:'string',minLength:1,maxLength:128};
const iata = {type:['string','null'],pattern:'^[A-Z]{3}$'};
const device = {type:'string',pattern:'^[a-f0-9]{64}$'};
const publicKey = {type:'string',pattern:'^[A-Fa-f0-9]{64}$'};
const state = {type:'string',enum:['registered','probation','review','trusted','quarantined','revoked']};
const migration = {enum:[null,'testing','barrier','signed','rollback']};
const method = {enum:['password','none','device']};
const object = (properties:Schema,required=Object.keys(properties)) => ({type:'object',properties,required,additionalProperties:false});
const list = (items:Schema)=>({type:'array',items});
const header = (name:string,schema:Schema=text,required=true)=>({in:'header',name,required,schema});
const csrf = header('X-CSRF-Token',{type:'string',description:'Double-submit value from GET /api/owner/csrf'});
const registration = {in:'cookie',name:'__Host-ukmesh-device',required:true,
  description:'Secure, HTTP-only, Strict cookie set by the start operation',schema:device};
const errors=Object.fromEntries(Object.entries({
  '401':'Sign-in changed or missing','403':'Session, secure origin or CSRF validation failed',
  '404':'Registration unavailable or device outside account scope','409':'Conflict or proof not accepted',
  '410':'Expired transaction or delivery already consumed','422':'Handle unavailable','503':'Service unavailable',
}).map(([code,description])=>[code,{description,responseSchema:object({error:text})}]));

const devicePost=(name:string,summary:string,requestSchema:Schema,responseSchema:Schema):ApiContract=>({
  method:'POST',access:'public',path:'/device-enrollment/'+name,summary,requestSchema,responseSchema,
  queryParameters:[header('Origin',{enum:['https://dev.ukmesh.com','https://www.ukmesh.com'],description:'Must match the selected site exactly'}),csrf,...(name==='start'||name==='availability'?[]:[registration])],
  additionalResponses:errors,
});

export const deviceContracts: ApiContract[]=[
  {method:'GET',access:'public',path:'/device-enrollment/options',
    summary:'Check signed registration availability, reporting regions and current owner. Only the proving browser sees an unissued delivery.',
    responseSchema:{oneOf:[object({enabled:{const:false}}),object({enabled:{const:true},transport:flag,owner:{type:['string','null']},
      temporary:{type:'boolean',description:'New DEV observers expire one hour after USB proof. Reporting stays private.'},
      migration:flag,regions:list({type:'string',pattern:'^[A-Z]{3}$'}),
      pending:object({id,username,device,iata,expires:count})},['enabled','transport','owner','migration','regions'])]}},
  devicePost('availability','Check a proposed username without reserving it or starting a USB challenge',
    object({handle:{type:'string',pattern:'^[a-z][a-z0-9-]{0,23}$'}}),object({available:{const:true}})),
  devicePost('start','Reserve a handle and bind a one-use USB challenge to the browser and exact account',
    object({publicKey,operation:{enum:['register','link','migrate']},iata:{type:'string',pattern:'^(?:[A-Z]{3})?$'},
      expectedOwner:{type:['string','null']},handle:{type:'string',pattern:'^[a-z][a-z0-9-]{0,23}$'}},
    ['publicKey','operation','expectedOwner']),object({id,digest:device,expires:{...count,description:'Expiry in Unix milliseconds'},username})),
  devicePost('prove','Consume a USB signature and grant owner access. A link does not enable reporting.',
    object({id,signature:{type:'string',pattern:'^[a-fA-F0-9]{128}$'},setupName:{type:'string',minLength:1,maxLength:31}},['id','signature']),object({username,credentials:flag,linked:flag})),
  devicePost('credentials','Issue the fixed portal password once. No replacement or recovery is available.',
    object({id}),object({username,password:{type:'string',pattern:'^[A-Za-z0-9_-]{24}$',readOnly:true}})),
  devicePost('activate','Approve slot 1 configuration after ownership and any credential acknowledgement',
    object({id,publicKey,confirm:{const:true},saved:{const:true}}),object({active:{const:true}})),
  {method:'GET',access:'public',path:'/device-enrollment/status',summary:'Poll the current transaction without credentials',
    queryParameters:[registration,header('X-Registration-Id',id)],additionalResponses:errors,
    responseSchema:object({username,proved:flag,credentials:flag,configured:flag,state,expiresAt:time,authenticated:flag,connected:flag,status:flag,received:flag},
      ['username','proved','credentials','configured'])},
  {method:'GET',access:'owner',path:'/owner/observers/:key/verification',
    summary:'Show only this owner’s device milestones and private totals. No witness details.',
    responseSchema:object({state,iata,method,migration,registeredAt:time,expiresAt:maybeTime,activatedAt:maybeTime,authenticatedAt:maybeTime,
      connected:flag,lastStatusAt:maybeTime,firstRxAt:maybeTime,lastRxAt:maybeTime,nextCheck:maybeTime,trustedAt:maybeTime,
      distinctReceptions:count,extended:flag,assessedThrough:maybeTime}),additionalResponses:errors},
];

const totals=object({distinct:count,matched:count,owners:count,hours:count,serious:count});
const base={key:publicKey,owner:username,state,iata,registered_at:time,next_check:maybeTime,migration};
const queue='/local-api/operator/observer-verification';
const filter=(name:string,schema:Schema)=>({name,in:'query',required:false,schema});
export const verificationContracts:ApiContract[]=[
  {method:'GET',path:queue,access:'operator',summary:'Filter the local observer review queue, 50 devices per page',
    queryParameters:[filter('state',state),filter('iata',{type:'string',pattern:'^[A-Z]{3}$'}),filter('flags',{enum:['open']}),
      filter('age',{...count,maximum:9999,description:'Minimum age in hours'}),filter('offset',{...count,maximum:999999})],
    responseSchema:object({items:list(object({...base,age_hours:count,flags:count,totals:{anyOf:[totals,{type:'null'}]}})),offset:count,more:flag})},
  {method:'GET',path:queue+'/:key',access:'operator',summary:'Inspect evidence, witnesses, incidents, daily checks and decisions',
    responseSchema:object({...base,first_rx_at:maybeTime,last_rx_at:maybeTime,authenticated_at:maybeTime,last_status_at:maybeTime,
      extend_through:maybeTime,trusted_at:maybeTime,witness_at:maybeTime,revision:count,connected:flag,publishing_method:method,
      start:time,totals,witnesses:list(username),timeline:list(count),canMigrate:flag,canPromote:flag,
      incidents:list(object({id,category:text,serious:flag,detected_at:time,resolved_at:maybeTime})),
      windows:list(object({start_at:time,end_at:time,assessed_at:time,policy:text,outcome:text,totals,reasons:list(text)})),
      history:list(object({occurred_at:time,actor:text,action:text,previous_state:{type:['string','null']},new_state:text,reason:text}))})},
  {method:'POST',path:queue+'/:key/action',access:'operator',summary:'Confirm an audited state change against the displayed revision',
    queryParameters:[header('Idempotency-Key',{type:'string',minLength:16,maxLength:128}),
      header('X-CSRF-Token',{type:'string',description:'Required with an operator browser session'},false)],
    requestSchema:object({action:{enum:['approve','extend','reassess','resolve','quarantine','restore','revoke',
      'begin-cutover','finish-cutover','rollback','allow-extra']},revision:count,reason:{type:'string',minLength:4,maxLength:500},
      confirmed:{const:true},incident:id,barrierDrained:flag},['action','revision','reason','confirmed']),
    responseSchema:object({state,replay:flag}),additionalResponses:{
      '409':{description:'Stale revision, ineligible action or reused idempotency key',responseSchema:object({error:text})}}},
];
