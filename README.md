# Hello Stranger: deploy guide

## Files
- server.js        matching and chat server (Node.js)
- package.json     dependencies and start command
- public/index.html  the website itself
- .gitignore

## Run on your computer
1. Install Node.js 18 or newer from nodejs.org
2. In this folder run:  npm install
3. Then:               npm start
4. Open http://localhost:3000 in two browser tabs and chat with yourself.

## Put it online (Render, easiest)
1. Create a free account at github.com and make a new repository.
2. Upload all files here (keep index.html inside the public folder).
3. Create an account at render.com, click New > Web Service, connect the repository.
4. Settings: Runtime Node, Build Command  npm install, Start Command  npm start.
5. Choose a plan and deploy. You get a https://yourname.onrender.com address.
   Note: the free plan sleeps after inactivity. For a real site use the cheapest paid plan.
   Railway.app and Fly.io work the same way.
6. WebSockets and HTTPS work automatically on these hosts.

## Your own domain
1. Buy a domain (Namecheap, Cloudflare, Porkbun).
2. In your host's dashboard add it as a custom domain and copy the DNS records they show into your domain provider.
3. Submit the domain at search.google.com/search-console.

## Add your ads
1. Sign up as a publisher at adsterra.com (Monetag is a backup) and add your live domain.
2. Create a Banner 300x250 ad unit and copy its code.
3. In public/index.html find:  <div class="slot">Ad slot: paste your ad network code here</div>
   and replace the text inside with the code. Redeploy.
4. The pop-up shows after every 3rd chat. Change AD_EVERY near the top of the script to adjust.

## Settings (environment variables, optional)
- SHOW_ONLINE_FROM  show online count once this many are online (default 50)
- SHOW_CHATS_FROM   show chats today once it reaches this (default 25)
- PORT              set automatically by most hosts

## Before you promote it
- Test locked chat, report and ban in two tabs.
- Add a Terms and Privacy page. Bans and locks are in memory and reset on restart.
- Keep the 18+ gate and report button. Consider adding moderation as traffic grows.
