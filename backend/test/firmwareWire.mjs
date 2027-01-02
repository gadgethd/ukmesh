// Wire compatibility with the reviewed Rust code. The fixture writes binary
// to a private pipe. Never echo a token, frame, key or signature on failure.
import assert from 'node:assert/strict';
import { randomBytes } from 'node:crypto';
import { spawnSync } from 'node:child_process';
import test from 'node:test';
import { verifyEnrollmentSignature } from '../src/owner/enrollmentProof.ts';
import { frame, validatePublish, verifyConnect, verifyWill } from '../src/device/wire.ts';
import { boards } from '../../frontend/src/features/mcrs/release.mjs';

const instant = Date.UTC(2026,0,1);
for (const [index,board] of boards.entries()) {
  test('Reviewed MCRS host frames and ownership proof for '+board.name,async()=>{
    const path=process.env.MCRS_HOST_FIXTURE;
    assert.ok(path,'Provide the compiled observer_fixture executable in MCRS_HOST_FIXTURE');
    const digest=randomBytes(32).toString('hex');
    const result=spawnSync(path,[],{
      input:Buffer.concat([Buffer.of(index),Buffer.from(digest)]),
      maxBuffer:24*1024, timeout:10_000, env:{},
    });
    assert.equal(result.status,0,'MCRS host example failed');
    const data=result.stdout;
    const key=data.subarray(0,32).toString('hex').toUpperCase();
    const signature=data.subarray(32,96).toString('hex').toUpperCase();
    assert.equal(await verifyEnrollmentSignature(key,digest,signature),true);
    let offset=96;
    function read() {
      const length=data.readUInt32BE(offset);
      offset+=4;
      assert.ok(length<=4096 && offset+length<=data.length);
      const packet=frame(data.subarray(offset,offset+length));
      offset+=length;
      return packet;
    }
    const connect=read();
    assert.equal(connect.cmd,'connect');
    assert.ok((await verifyConnect(connect,instant)).key===key);
    verifyWill(connect,key,'LHR',instant);
    const status=await validatePublish(read(),key,'LHR',instant);
    assert.equal(status.rx,false);
    const online=JSON.parse(status.payload);
    assert.equal(online.model,board.model);
    assert.equal(online.radio,'869.618,62.500,8,8');
    assert.equal(online.status,'online');
    const tx=await validatePublish(read(),key,'LHR',instant);
    const rx=await validatePublish(read(),key,'LHR',instant);
    assert.equal(tx.rx,false);
    assert.equal(rx.rx,true);
    assert.ok(rx.packetId && rx.packetId===tx.packetId);
    assert.equal(offset,data.length);
    data.fill(0);
  });
}
