"""Search topics spanning app categories; reviewed as queries, not a claimed app list."""
from __future__ import annotations

# Keep categories interleaved so a short run does not cover only games or shopping.
TOPICS = {
    'education': 'học tiếng Anh|học tiếng Nhật|học tiếng Hàn|học tiếng Trung|học toán|luyện thi|từ điển|học lập trình|học nhạc|học lái xe|flashcards|online courses|language learning|school homework|science learning|kids learning',
    'finance': 'ngân hàng|ví điện tử|quản lý chi tiêu|tiết kiệm|thuế điện tử|bảo hiểm|chứng khoán|kế toán|hóa đơn|tỷ giá|budget planner|expense tracker|banking|investment tracker|invoice maker|personal finance',
    'health': 'sức khỏe|bệnh viện|đặt lịch khám|nhà thuốc|thiền|giấc ngủ|đếm bước chân|tập gym|yoga|dinh dưỡng|chạy bộ|đạp xe|fitness workout|period tracker|water reminder|mental wellness',
    'travel': 'du lịch|đặt vé xe|vé tàu|đặt phòng|vé máy bay|bản đồ|dẫn đường|xe buýt|giao thông|bãi đỗ xe|travel guide|flight tracker|offline maps|hotel booking|public transport|camping',
    'shopping': 'mua sắm|siêu thị|thời trang|mỹ phẩm|đồ điện tử|mẹ và bé|đồ gia dụng|sách|thực phẩm|mã giảm giá|shopping mall|grocery shopping|price comparison|second hand|loyalty rewards|online marketplace',
    'productivity': 'ghi chú|lịch làm việc|quản lý công việc|nhắc việc|quét tài liệu|đọc PDF|bảng tính|thuyết trình|chữ ký số|quản lý dự án|to do list|calendar planner|document scanner|office documents|habit tracker|time tracking',
    'tools': 'máy tính|đo lường|la bàn|đèn pin|mã QR|dịch ngôn ngữ|bàn phím|quản lý tệp|nén tệp|điều khiển từ xa|file manager|calculator|qr scanner|password manager|wifi analyzer|smart home',
    'media': 'chỉnh sửa ảnh|chỉnh sửa video|máy ảnh|ảnh ghép|vẽ tranh|thiết kế logo|ghi âm|đổi giọng nói|xóa nền|làm hoạt hình|photo editor|video editor|screen recorder|music maker|digital drawing|camera filters',
    'entertainment': 'nghe nhạc|xem phim|truyền hình|podcast|radio|karaoke|truyện tranh|đọc truyện|sách nói|lịch chiếu phim|music player|video player|streaming movies|audiobooks|comic reader|internet radio',
    'social': 'nhắn tin|gọi video|mạng xã hội|cộng đồng|hẹn hò|tìm bạn|diễn đàn|chia sẻ ảnh|livestream|trò chuyện nhóm|messenger|video calling|social network|community chat|dating|family locator',
    'lifestyle': 'nấu ăn|công thức món ăn|trang trí nhà|làm vườn|thú cưng|cưới hỏi|lịch âm|tử vi|thời tiết|nhật ký|recipe cookbook|home design|gardening|pet care|journal diary|weather forecast',
    'work': 'tìm việc|tuyển dụng|bất động sản|quản lý bán hàng|quản lý kho|chấm công|vận chuyển|giao hàng|dịch vụ công|ký hợp đồng|job search|business crm|inventory management|real estate|freelance|team collaboration',
    'games': 'game giải đố|game chiến thuật|game đua xe|game bóng đá|game nông trại|game nhập vai|game bắn súng|game sinh tồn|game mô phỏng|game âm nhạc|puzzle games|strategy games|racing games|sports games|role playing games|simulation games',
    'more_games': 'cờ vua|cờ tướng|sudoku|ô chữ|xếp hình|bida|bóng rổ|thời trang game|nấu ăn game|nuôi thú game|word games|board games|arcade games|adventure games|idle games|card games',
    'news': 'tin tức|báo điện tử|thể thao|bóng đá|kinh tế|công nghệ|khoa học|pháp luật|đài phát thanh|tạp chí|news reader|sports scores|technology news|local news|magazine reader|rss reader',
    'family': 'mang thai|nuôi dạy con|học chữ|học đọc|tô màu|trò chơi trẻ em|an toàn gia đình|lịch gia đình|kể chuyện bé|âm thanh trẻ em|pregnancy tracker|parenting|baby tracker|preschool learning|coloring kids|family organizer',
}
def search_queries():
    groups = [text.split('|') for text in TOPICS.values()]
    base = [group[i] for i in range(max(map(len, groups))) for group in groups if i < len(group)]
    # More specific Vietnamese queries find apps missed by the broad category query.
    extra = [f'{term} Việt Nam' for term in base if any(ord(c) > 127 for c in term)]
    return list(dict.fromkeys(base + extra))
