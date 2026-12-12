(function(root){
"use strict";
if(root.V9_INSTRUMENT_CATALOG)return;
const DEFINITIONS=[["MSFT","MSFTUSDT","Microsoft","microsoft","Stocks"],["GOOGL","GOOGLUSDT","Alphabet","google","Stocks"],["NVDA","NVDAUSDT","NVIDIA","nvidia","Stocks"],["OPENAI","OPENAIUSDT","OpenAI","openai","Stocks"],["TSM","TSMUSDT","TSMC","tsmc","Stocks"],["MU","MUUSDT","Micron","micron","Stocks"],["SNDK","SNDKUSDT","SanDisk","sandisk","Stocks"],["SKHYNIX","SKHYUSDT","SK hynix","sk-hynix","Stocks"],["MRVL","MRVLUSDT","Marvell","marvell","Stocks"],["GLW","GLWUSDT","Corning","corning","Stocks"],["HOOD","HOODUSDT","Robinhood","robinhood","Stocks"],["SPCX","SPCXUSDT","SpaceX","spacex","Stocks"],["BTC","BTCUSDT","Bitcoin","bitcoin","Core"],["HYPE","HYPEUSDT","Hyperliquid","hyperliquid","Core"],["XAU","XAUUSDT","Gold","gold","Core"],["CL","CLUSDT","Crude Oil","crude-oil","Core"]];
root.V9_INSTRUMENT_CATALOG=Object.freeze(DEFINITIONS.map(([symbol,contract,name,logo,logoGroup])=>Object.freeze({symbol,contract,name,logo,logoGroup,category:logoGroup==="Stocks"?"美股巨头":"核心能源",signalSymbol:symbol==="SKHYNIX"?"SKHY":symbol})));
})(globalThis);
