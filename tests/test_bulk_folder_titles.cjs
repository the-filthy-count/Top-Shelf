const fs=require('fs'),vm=require('vm'),assert=require('assert');
const source=fs.readFileSync('static/queue.js','utf8');
const start=source.indexOf('  function _bulkFolderSuggestedTitle'),end=source.indexOf('  function _bulkFolderRecordedDate',start);
const ctx={};vm.createContext(ctx);vm.runInContext(source.slice(start,end),ctx);
function clean(filename,folder){return ctx._bulkFolderSuggestedTitle({filename},folder);}
assert.equal(clean('[What Girls Do For Daddy] WhatGirlsDo4Daddy - A New Scene.mp4','What Girls Do For Daddy'),'A New Scene');
assert.equal(clean('Jane Doe/[Jane Doe] JaneDoe - Scene_Title.1080p.x264 [TS-a123].mp4','Jane Doe'),'Scene Title');
assert.equal(clean('[Studio] Studio - [Part 2] Interview 2024.mp4','Studio'),'[Part 2] Interview 2024');
assert.equal(clean('Annabelle - Part 4.mp4','Ann'),'Annabelle - Part 4');
assert.equal(clean('[Other Series] Scene 2.mp4','Studio'),'[Other Series] Scene 2');
assert.equal(clean('[Léa Pam] LéaPam - Scene 2.0 [720p].mp4','Léa Pam'),'Scene 2.0');
assert(source.includes('const guessTitle = _bulkFolderSuggestedTitle(f, name);'));
console.log('PASS: manual titles strip routing prefixes and technical noise, preserving descriptive text');
