mergeInto(LibraryManager.library, {
  Jupiter_GetQueryParam: function (namePtr) {
    var name = UTF8ToString(namePtr);
    var value = "";
    try {
      if (typeof window !== "undefined" && window.location && window.location.search) {
        value = new URLSearchParams(window.location.search).get(name) || "";
      }
    } catch (e) {
      value = "";
    }
    var bufferSize = lengthBytesUTF8(value) + 1;
    var buffer = _malloc(bufferSize);
    stringToUTF8(value, buffer, bufferSize);
    return buffer;
  }
});
