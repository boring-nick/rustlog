const TWITCH_OAUTH = 'https://id.twitch.tv/oauth2';
const STATE_KEY = 'optout-state';
const CODE_SECONDS = 60;

const $ = (id) => document.getElementById(id);

const show = (visible, ...others) => {
  $(visible).hidden = false;
  for (const id of others) $(id).hidden = true;
};

const notify = (id, text = '', isError = true) => {
  $(id).textContent = text;
  $(id).classList.toggle('error', isError);
};

/** Runs a click handler with its button off, and shows what went wrong under it. */
const onClick = (buttonId, noticeId, handler) => {
  const button = $(buttonId);
  button.addEventListener('click', async () => {
    button.disabled = true;
    notify(noticeId);
    try {
      await handler();
    } catch (err) {
      console.error(err);
      notify(noticeId, err instanceof UserError ? err.message : 'Something went wrong, please try again.');
    } finally {
      button.disabled = false;
    }
  });
};

/** An error whose message is meant for the person on the page. */
class UserError extends Error {}

const request = async (url, options) => {
  const response = await fetch(url, options);
  if (response.status === 429) throw new UserError('Too many requests, please try again later.');
  if (!response.ok) throw new Error(`${url} answered ${response.status}`);
  return response.json();
};

// #region Sign in with Twitch

/**
 * The signed in account. Twitch hands the token over in the URL's fragment, which browsers never
 * send to a server, and it only ever lives in this variable.
 * @type {{ token: string, clientId: string, login: string } | null}
 */
let session = null;

const signIn = async ({ switchAccount = false } = {}) => {
  const { clientId } = await request('/optout/config');

  const state = Array.from(crypto.getRandomValues(new Uint8Array(16)), (b) => b.toString(16).padStart(2, '0')).join('');
  sessionStorage.setItem(STATE_KEY, state);

  const params = new URLSearchParams({
    client_id: clientId,
    redirect_uri: `${location.origin}/`,
    response_type: 'token',
    scope: '',
    state,
  });
  if (switchAccount) params.set('force_verify', 'true');

  location.assign(`${TWITCH_OAUTH}/authorize?${params}`);
};

/** Ends the token at Twitch, it has no use after this page. */
const revoke = async ({ token, clientId }) => {
  try {
    await fetch(`${TWITCH_OAUTH}/revoke`, {
      method: 'POST',
      body: new URLSearchParams({ client_id: clientId, token }),
      keepalive: true,
    });
  } catch (err) {
    console.error('Could not revoke the token', err);
  }
};

/** Picks up what Twitch sent back: a token in the fragment, or an error in the query. */
const finishSignIn = async () => {
  const result = new URLSearchParams(location.hash.slice(1) || location.search);
  const token = result.get('access_token');
  const error = result.get('error');
  if (!token && !error) return;

  // out of the address bar and the history before anything else
  history.replaceState(null, '', '/');

  const state = sessionStorage.getItem(STATE_KEY);
  sessionStorage.removeItem(STATE_KEY);

  if (error) {
    notify('twitch-notice', error === 'access_denied' ? 'You cancelled the sign in.' : 'Twitch could not sign you in.');
    return;
  }

  // a sign in this tab didn't start, such as a link with someone else's token
  if (!state || state !== result.get('state')) {
    notify('twitch-notice', 'That sign in expired, please try again.');
    return;
  }

  $('sign-in').disabled = true;
  try {
    const user = await request(`${TWITCH_OAUTH}/validate`, { headers: { Authorization: `OAuth ${token}` } });
    session = { token, clientId: user.client_id, login: user.login };
    $('login').textContent = user.login;
    show('signed-in', 'signed-out');
  } catch (err) {
    console.error(err);
    notify('twitch-notice', 'Twitch could not sign you in, please try again.');
  } finally {
    $('sign-in').disabled = false;
  }
};

onClick('sign-in', 'twitch-notice', () => signIn());

onClick('switch-account', 'twitch-notice', async () => {
  await revoke(session);
  await signIn({ switchAccount: true });
});

onClick('confirm', 'twitch-notice', async () => {
  const response = await fetch('/optout/twitch', {
    method: 'POST',
    headers: { Authorization: `Bearer ${session.token}` },
  });

  if (response.status === 401) {
    session = null;
    show('signed-out', 'signed-in');
    throw new UserError('Your sign in expired, please sign in again.');
  }
  if (response.status === 429) throw new UserError('Too many requests, please try again later.');
  if (!response.ok) throw new UserError('You are not opted out yet, please try again.');

  const { login } = await response.json();
  $('done-login').textContent = login;
  show('done', 'signed-in');

  await revoke(session);
  session = null;
});

// #endregion

// #region Type it in chat

let countdown;

onClick('get-code', 'chat-notice', async () => {
  const code = await request('/optout', { method: 'POST' });
  const expiresAt = Date.now() + CODE_SECONDS * 1000;

  $('command').textContent = `!rustlog optout ${code}`;
  $('seconds').textContent = CODE_SECONDS;
  show('chat-code', 'chat-start');

  clearInterval(countdown);
  countdown = setInterval(() => {
    const left = Math.ceil((expiresAt - Date.now()) / 1000);
    $('seconds').textContent = Math.max(left, 0);
    if (left > 0) return;

    clearInterval(countdown);
    show('chat-start', 'chat-code');
    notify('chat-notice', 'That code ran out. If you sent it in time, you are opted out.', false);
  }, 500);
});

onClick('copy', 'chat-notice', async () => {
  try {
    await navigator.clipboard.writeText($('command').textContent);
  } catch {
    throw new UserError('Could not copy it, please select the text instead.');
  }
  $('copy').textContent = 'Copied';
  setTimeout(() => ($('copy').textContent = 'Copy'), 1500);
});

// #endregion

finishSignIn();
