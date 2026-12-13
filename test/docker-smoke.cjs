// The Linux CI container shares the runner's loopback network.
const { Chain, Upstream } = require('./fixtures.cjs');
const fs = require('node:fs');
const yaml = require('js-yaml');

async function main() {
  const config = yaml.load(fs.readFileSync('config.example.yaml', 'utf8'));
  const ids = { 'base-mainnet': 8453, 'optimism-sepolia': 11155420, 'scroll-mainnet': 534352 };
  for (const network of config.networks) {
    const chain = new Chain({ seed: ids[network.name] });
    // An empty call to the zero address succeeds with empty return data.
    const callAt = chain.callAt.bind(chain);
    chain.callAt = (to, data, height) => to === "0x" + "0".repeat(40) && data === "0x"
      ? { result: "0x" } : callAt(to, data, height);
    for (let i = 0; i < 512; i++) chain.mine();
    for (const role of ['primary', 'fallback']) {
      if (!network[role]) continue;
      const upstream = await new Upstream({ chain, chainId: ids[network.name] }).start();
      network[role] = upstream.url;
    }
  }
  fs.writeFileSync('config.yaml', JSON.stringify(config));
}
main().catch(error => { console.error(error); process.exit(1); });
