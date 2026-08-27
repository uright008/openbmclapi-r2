import { config as d } from 'dotenv'; d();
import { S3Client, HeadObjectCommand } from '@aws-sdk/client-s3';
const s3 = new S3Client({ region:'auto', endpoint: process.env.R2_API.replace(/\/$/,''), credentials:{accessKeyId:process.env.R2_AK,secretAccessKey:process.env.R2_SK}, forcePathStyle:true });
const key = process.argv[2] ?? 'measure/1';
const h = await s3.send(new HeadObjectCommand({ Bucket: process.env.R2_BUCKET, Key: key }));
console.log(JSON.stringify({key, CacheControl:h.CacheControl, ContentType:h.ContentType, ContentDisposition:h.ContentDisposition, AcceptRanges:h.AcceptRanges, LastModified:h.LastModified, ETag:h.ETag, size:h.ContentLength}, null, 1));
