import { config as d } from 'dotenv'; d();
import { S3Client, ListObjectsV2Command } from '@aws-sdk/client-s3';
const s3 = new S3Client({region:'auto', endpoint:process.env.R2_API.replace(/\/$/,''), credentials:{accessKeyId:process.env.R2_AK,secretAccessKey:process.env.R2_SK}, forcePathStyle:true});
let token, n=0, bytes=0, last=[];
do {
  const r = await s3.send(new ListObjectsV2Command({Bucket:process.env.R2_BUCKET, Prefix:'measure/', ContinuationToken:token, MaxKeys:1000}));
  for (const o of r.Contents??[]) { n++; bytes += o.Size??0; last.push(`${o.Key}=${o.Size}`); }
  token = r.IsTruncated ? r.NextContinuationToken : undefined;
} while (token);
console.log(`measure 对象 ${n} 个, ${(bytes/1048576).toFixed(0)} MiB`);
console.log('最后 8 个:', last.slice(-8).join(' '));
