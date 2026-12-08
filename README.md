# Hosts 2

## About
Hosts2 functions as a decentralized DNS cache system. It does not exist to replace existing centralized infrastructure but instead exists as an emergency fallback for communications to resolve to the correct holder in the event of an outage. Service addresses are announced to the swarm and its propagated throughout the network. Even if a service does not announce itself it can still be referenced by other peers. Allowing the entire internet to be locally mapable. The idea is no one peer needs to know the entire network to arrive to a resolution. The data is stored on local machines within a Comma Separated Value file hosts2.csv. Making it readable on any system and easy to manually transcribe or exchange by a human if necessary. Hosts2 is web browser extension both for portability and ease of integration.

## Development Status
The core system is implemented. Though there are some issues surrounding guaranteed non-malicious resolutions due to browser limitations preventing a domain's certificate from being verified directly. Instead there is a system in place that should be fine as long as malicious actors do not hold a majority in the network.

## Dependencies
All dependencies are listed in `package.json` in `server`. Use `npm i` to install them. Additionally the client depends on the Chrome or Chromium web browser.

## How LLMs were used
Most if not all the code is AI generated but was done so in segments with specific prompts. It was a combination of a human mind and the work of an AI. (No specific model was used, I moved between multiple platforms) Most of the time the LLMs I used were capable of generating any code I needed as long as I provided enough specificity in my prompts. However, because this project is uncommon, I actually think the LLM was starting to limit me. There is a lack of data for the LLM to immediately understand the point/use case for such a project. Because of this, it struggled to understand and identify how infrastructure should be built and potential vulnerabilities that can appear from it in this case. The project is a useful proof of concept but I think a real world production version would require more human attention.

## Client Setup
Load the unpacked extension found in `src`: https://developer.chrome.com/docs/extensions/get-started/tutorial/hello-world#load-unpacked

## Server Setup
In `server` run `npm i` to install required packages, then run `node index.js` to run the swarm server. For demo/test peers run `npm run swarm -- --peers=YOUR_VALUE --visits=YOUR_VALUE` (Recommended peers 15, visits 100)
