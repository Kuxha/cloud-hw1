var checkout = {};

// ---- Stable session id per browser ----
const LEX_SESSION_KEY = 'lexSessionId';
let lexSessionId = localStorage.getItem(LEX_SESSION_KEY);
if (!lexSessionId) {
  lexSessionId = Date.now() + '-' + Math.random().toString(36).slice(2);
  localStorage.setItem(LEX_SESSION_KEY, lexSessionId);
}

$(document).ready(function () {
  var $messages = $('.messages-content'),
    d, h, m, i = 0;

  $(window).on('load', function () {
    $messages.mCustomScrollbar();
    insertResponseMessage('Hi there, I\'m your personal Concierge. How can I help?');
  });

  function updateScrollbar() {
    $messages.mCustomScrollbar("update")
      .mCustomScrollbar('scrollTo', 'bottom', { scrollInertia: 10, timeout: 0 });
  }

  function setDate() {
    d = new Date();
    if (m != d.getMinutes()) {
      m = d.getMinutes();
      $('<div class="timestamp">' + d.getHours() + ':' + m + '</div>')
        .appendTo($('.message:last'));
    }
  }

  // Call API Gateway (SDK) and normalize to { data: <parsed> }
  function callChatbotApi(message) {
    return sdk.chatbotPost(
      {},
      {
        sid: lexSessionId, // <— add this fallback
        messages: [{ type: 'unstructured', unstructured: { text: message } }]
      },
      { queryParams: { sid: lexSessionId } } // primary path
    ).then(function (response) {
      var payload = (response && response.data && response.data.body)
        ? JSON.parse(response.data.body)
        : (response && response.data) ? response.data : response;
      return { data: payload };
    });
  }


  function insertMessage() {
    var msg = $('.message-input').val();
    if ($.trim(msg) === '') return false;

    $('<div class="message message-personal">' + msg + '</div>')
      .appendTo($('.mCSB_container')).addClass('new');

    setDate();
    $('.message-input').val(null);
    updateScrollbar();

    callChatbotApi(msg)
      .then(function (response) {
        console.log('SDK response (normalized):', response);
        var data = response.data;

        if (data && data.messages && data.messages.length > 0) {
          for (var idx = 0; idx < data.messages.length; idx++) {
            var message = data.messages[idx];
            if (message.type === 'unstructured') {
              insertResponseMessage(message.unstructured.text);
            } else if (message.type === 'structured' && message.structured.type === 'product') {
              insertResponseMessage(message.structured.text);
              setTimeout(function () {
                var html = '<img src="' + message.structured.payload.imageUrl + '" witdth="200" height="240" class="thumbnail" /><b>' +
                  message.structured.payload.name + '<br>$' +
                  message.structured.payload.price +
                  '</b><br><a href="#" onclick="' + message.structured.payload.clickAction + '()">' +
                  message.structured.payload.buttonLabel + '</a>';
                insertResponseMessage(html);
              }, 1100);
            } else {
              console.log('not implemented');
            }
          }
        } else {
          insertResponseMessage('Oops, something went wrong. Please try again.');
        }
      })
      .catch(function (error) {
        console.log('an error occurred', error);
        insertResponseMessage('Oops, something went wrong. Please try again.');
      });
  }

  // Handlers
  $('.message-submit').click(function () { insertMessage(); });

  $(window).on('keydown', function (e) {
    if (e.which === 13) {
      insertMessage();
      return false;
    }
  });

  function insertResponseMessage(content) {
    $('<div class="message loading new"><figure class="avatar"><img src="https://media.tenor.com/images/4c347ea7198af12fd0a66790515f958f/tenor.gif" /></figure><span></span></div>')
      .appendTo($('.mCSB_container'));
    updateScrollbar();

    setTimeout(function () {
      $('.message.loading').remove();
      $('<div class="message new"><figure class="avatar"><img src="https://media.tenor.com/images/4c347ea7198af12fd0a66790515f958f/tenor.gif" /></figure>' + content + '</div>')
        .appendTo($('.mCSB_container')).addClass('new');
      setDate();
      updateScrollbar();
      i++;
    }, 500);
  }
});
