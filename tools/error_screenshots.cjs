// Local fixtures for the ignored error storage study. No application data or network requests.
const { chromium } = require('playwright');
const fs = require('node:fs/promises');
const path = require('node:path');
const { createHash } = require('node:crypto');

async function main() {
  const root = process.argv[2] || 'target/error-screenshots';
  await fs.mkdir(root, {recursive: true});
  const browser = await chromium.launch({executablePath: process.env.CHROMIUM_BIN});
  try {
    const page = await browser.newPage({viewport: {width: 1280, height: 720}, offline: true});
    const client = await page.context().newCDPSession(page);
    await page.setContent(`<style>
      body{margin:0;background:#f3f5f9;color:#223550;font:16px sans-serif}
      header{padding:20px 60px;background:#1a2840;color:white}
      main{margin:40px 150px;padding:32px;background:white;border-radius:12px}
      h2{color:#982315}code{font:17px monospace}p{padding:8px 0;border-bottom:1px solid #dbdbdb}
      span{float:right}button{padding:10px 24px;color:white;background:#2355a0;border:none}
    </style><header>Store &nbsp; / &nbsp; Checkout <span>My account</span></header>
    <main><h2>Payment failed</h2>We could not confirm your payment. Please try again.
    <p>Reference &nbsp; <code></code></p><h3>Order summary</h3><section></section>
    <button>Retry payment</button></main>`);
    for (const scenario of ['reference', 'orders']) {
      for (let i=0; i<32; i++) {
        const id = createHash('sha256').update(String(i)).digest('hex').slice(0,16);
        await page.evaluate(({id,scenario}) => {
          document.querySelector('code').textContent = id;
          const values = scenario === 'orders' ? id : '0123456789abcdef';
          document.querySelector('section').innerHTML = [0,1,2,3].map(n =>
            '<p>Product '+values.slice(n*3,n*3+3)+'<span>€ '+parseInt(values.slice(n*3,n*3+2),16)+'.00</span></p>').join('');
        }, {id,scenario});
        const { data } = await client.send('Page.captureScreenshot', {format:'webp', quality:80});
        await fs.writeFile(path.join(root, scenario+'-'+i+'.webp'), Buffer.from(data, 'base64'));
      }
    }
    console.log(await browser.version(), root);
  } finally { await browser.close(); }
}
main().catch(e => { console.error(e); process.exitCode = 1; });
