// SPDX-License-Identifier: Apache-2.0

//! Stop word lists for Eastern European, Turkic, and Hellenic languages.
//! Source: Snowball project official lists + NLTK corpora.

pub static RUSSIAN: &[&str] = &[
    "без", "более", "бы", "был", "была", "были", "было", "быть", "в", "вам", "вас", "весь", "во",
    "вот", "все", "всего", "всех", "вы", "где", "да", "даже", "для", "до", "его", "ее", "если",
    "есть", "еще", "же", "за", "здесь", "и", "из", "или", "им", "их", "к", "как", "ко", "когда",
    "кто", "ли", "либо", "мне", "может", "мои", "моя", "мы", "на", "надо", "наш", "не", "него",
    "нее", "нет", "ни", "них", "но", "ну", "о", "об", "однако", "он", "она", "они", "оно", "от",
    "очень", "по", "под", "при", "про", "с", "свои", "себя", "так", "также", "такои", "там", "те",
    "тем", "то", "того", "тоже", "тои", "только", "том", "ты", "у", "уж", "уже", "хоть", "чего",
    "чеи", "чем", "что", "чтобы", "чье", "чья", "эта", "эти", "это", "я",
];

pub static TURKISH: &[&str] = &[
    "ama", "ancak", "arada", "ayrıca", "bana", "bazı", "belki", "ben", "benden", "beni", "benim",
    "beri", "bir", "bircok", "birkac", "biz", "bizden", "bize", "bizi", "bizim", "bu", "buna",
    "bunda", "bundan", "bunlar", "bunu", "bunun", "burada", "da", "daha", "de", "defa", "degil",
    "diye", "dolayı", "en", "gibi", "gore", "hangi", "hem", "henuz", "hep", "her", "herkes", "hic",
    "icin", "ile", "ise", "kadar", "karsın", "kendi", "ki", "kim", "mu", "mı", "nasıl", "ne",
    "neden", "nerde", "nerede", "nereye", "nicin", "niye", "o", "olan", "olarak", "oldu", "oluyor",
    "on", "ona", "ondan", "onlar", "onu", "onun", "orada", "oysa", "sen", "senden", "seni", "senin",
    "sey", "su", "tum", "ve", "veya", "ya", "yani", "yerine", "yine", "yoksa",
];

pub static HUNGARIAN: &[&str] = &[
    "a", "ahogy", "ahol", "aki", "akik", "akkor", "ami", "amikor", "annak", "arra", "az", "azok",
    "azon", "azt", "azzal", "bar", "be", "belul", "csak", "de", "e", "ebben", "eddig", "egy",
    "egyeb", "egyes", "el", "ellen", "elo", "elso", "elvegre", "en", "es", "ez", "ezek", "ezen",
    "ezt", "ezzel", "fel", "fele", "ha", "hanem", "hogy", "igen", "igy", "ill", "illetve", "is",
    "itt", "jobban", "jol", "kell", "ki", "kozott", "kozul", "legalabb", "legyen", "lehet", "lenne",
    "lesz", "lett", "maga", "magat", "majd", "mar", "mas", "meg", "melle", "mert", "miert", "mikor",
    "milyen", "minden", "mint", "mit", "mivel", "most", "nagy", "ne", "neha", "nehany", "nekem",
    "neki", "nelkul", "nem", "nincs", "o", "ok", "on", "ossze", "pedig", "persze", "ra", "s", "sem",
    "semmi", "sok", "szinte", "talan", "te", "tehat", "ti", "tobb", "ugy", "ugyanis", "ui", "utan",
    "utolso", "vagy", "vagyis", "valaki", "valami", "valamint", "valo", "van", "volna", "volt",
];

pub static CZECH: &[&str] = &[
    "a", "aby", "aj", "ale", "ani", "asi", "az", "bez", "bude", "budem", "budes", "by", "byl",
    "byla", "byli", "bylo", "ci", "co", "coz", "cz", "do", "ho", "ja", "jak", "jako", "je", "jeho",
    "jej", "jeji", "jejich", "jen", "ji", "jsem", "jsi", "jsme", "jsou", "jste", "ka", "kam", "kde",
    "kdo", "kdy", "kdyz", "ke", "ktera", "ktere", "kteri", "ktery", "kvuli", "ma", "me", "mi",
    "mit", "mne", "mnou", "na", "nad", "nase", "ne", "nebo", "nez", "nic", "o", "od", "on", "ona",
    "oni", "ono", "po", "pod", "podle", "pokud", "pouze", "pred", "pres", "pri", "pro", "proc",
    "proto", "protoze", "prvni", "s", "se", "si", "sice", "strana", "sve", "svuj", "ta", "tak",
    "take", "tato", "tedy", "ten", "tento", "to", "toho", "tohoto", "tom", "tomu", "tu", "tuto",
    "ty", "tyto", "u", "uz", "v", "ve", "vsak", "vsech", "za", "ze",
];

pub static POLISH: &[&str] = &[
    "a", "aby", "ach", "ale", "ani", "az", "bedzie", "bez", "bo", "by", "byc", "byli", "był",
    "była", "było", "co", "cos", "czy", "dla", "dlaczego", "do", "gdy", "gdyz", "gdzie", "go", "i",
    "ich", "ile", "im", "inny", "ja", "jak", "jakis", "je", "jeden", "jednak", "jego", "jej",
    "jesli", "jest", "jeszcze", "juz", "kazdy", "kiedy", "kilka", "kto", "ktora", "ktore", "ktory",
    "ku", "ma", "mnie", "moga", "moj", "moze", "mu", "na", "nad", "nam", "nas", "nasz", "nawet",
    "nic", "nie", "niego", "niej", "niz", "no", "o", "obok", "od", "on", "ona", "one", "oni", "ono",
    "oto", "pan", "po", "pod", "ponad", "przed", "przez", "przy", "sa", "sie", "ta", "tak", "takze",
    "tam", "te", "tego", "tej", "ten", "to", "tu", "tych", "tylko", "w", "wam", "was", "wiec",
    "wszyscy", "wszystko", "wy", "z", "za", "zas", "ze", "zeby",
];

pub static GREEK: &[&str] = &[
    "αι", "αλλα", "αν", "απο", "αυτα", "αυτες", "αυτη", "αυτο", "αυτοι", "αυτος", "αυτους", "για",
    "δε", "δεν", "εγω", "ειναι", "ειχε", "εκ", "εκει", "εμεις", "εν", "ενα", "ενας", "επι", "εσεις",
    "εσυ", "η", "θα", "και", "κατι", "κι", "με", "μετα", "μη", "μην", "μια", "μου", "μπορει", "να",
    "ο", "οι", "ον", "οπου", "οτι", "παρα", "πιο", "πολυ", "που", "πρεπει", "προς", "πως", "σε",
    "στα", "στη", "στην", "στο", "στον", "τα", "την", "της", "τι", "τις", "το", "τον", "τοτε",
    "του", "τους", "τω", "ως",
];
