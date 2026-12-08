/** Registers ts-loader.mjs for a child process: `node --import <this file> entry.ts`. Test support only. */
import { register } from 'node:module';

register('./ts-loader.mjs', import.meta.url);
