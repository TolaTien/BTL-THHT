-- =====================================================================
-- CHỦ ĐỀ 06: SO SÁNH TÍCH HỢP ĐỒNG BỘ (REST) VÀ BẤT ĐỒNG BỘ (RABBITMQ)
-- Khởi tạo hai database logic độc lập: academic_db và finance_db
-- Kèm hai tài khoản MySQL tách biệt để đảm bảo cách ly dữ liệu hoàn toàn
-- =====================================================================

-- ---------------------------------------------------------------------
-- 1. ACADEMIC DATABASE (Thành viên 1 phụ trách)
-- ---------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS academic_db
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE academic_db;

CREATE TABLE IF NOT EXISTS students (
    student_id VARCHAR(20) PRIMARY KEY,
    full_name VARCHAR(100) NOT NULL,
    major VARCHAR(100) NOT NULL DEFAULT 'Cong nghe thong tin',
    created_at VARCHAR(40) NOT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS enrollments (
    enrollment_id INT AUTO_INCREMENT PRIMARY KEY,
    student_id VARCHAR(20) NOT NULL,
    semester VARCHAR(20) NOT NULL,
    credits INT NOT NULL,
    tuition_per_credit DECIMAL(15, 2) NOT NULL DEFAULT 500000.00,
    CONSTRAINT fk_enrollments_student
        FOREIGN KEY (student_id) REFERENCES students(student_id)
        ON DELETE CASCADE
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS outgoing_events (
    id INT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    integration_mode ENUM('REST', 'RABBITMQ') NOT NULL,
    payload JSON NOT NULL,
    created_at VARCHAR(40) NOT NULL,
    sent_at VARCHAR(40) NULL,
    broker_confirmed_at VARCHAR(40) NULL,
    response_at VARCHAR(40) NULL,
    duration_ms DOUBLE NULL,
    http_status INT NULL,
    send_status VARCHAR(32) NOT NULL,
    error_message TEXT NULL,
    INDEX idx_outgoing_event_id (event_id),
    INDEX idx_outgoing_mode_status (integration_mode, send_status)
) ENGINE=InnoDB;

-- Dữ liệu giả lập cho Academic Service
INSERT IGNORE INTO students (student_id, full_name, major, created_at) VALUES
('SV001', 'Nguyen Van An', 'Cong nghe thong tin', '2026-11-29T08:00:00+07:00'),
('SV002', 'Tran Thi Binh', 'An toan thong tin', '2026-11-29T08:05:00+07:00'),
('SV003', 'Le Van Cuong', 'Khoa hoc may tinh', '2026-11-29T08:10:00+07:00'),
('SV004', 'Pham Minh Duc', 'Cong nghe da phuong tien', '2026-11-29T08:15:00+07:00'),
('SV005', 'Hoang Thu Ha', 'Ky thuat dien tu vien thong', '2026-11-29T08:20:00+07:00');

INSERT IGNORE INTO enrollments (enrollment_id, student_id, semester, credits, tuition_per_credit) VALUES
(1, 'SV001', '2026-1', 10, 500000.00),
(2, 'SV002', '2026-1', 12, 500000.00),
(3, 'SV003', '2026-1', 8,  500000.00),
(4, 'SV004', '2026-1', 15, 500000.00),
(5, 'SV005', '2026-1', 6,  500000.00);

-- ---------------------------------------------------------------------
-- 2. FINANCE DATABASE (Thành viên 2 phụ trách)
-- ---------------------------------------------------------------------
CREATE DATABASE IF NOT EXISTS finance_db
    CHARACTER SET utf8mb4
    COLLATE utf8mb4_unicode_ci;

USE finance_db;

CREATE TABLE IF NOT EXISTS tuition_bills (
    bill_id INT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) NOT NULL,
    student_id VARCHAR(20) NOT NULL,
    semester VARCHAR(20) NOT NULL,
    amount DECIMAL(15, 2) NOT NULL,
    currency VARCHAR(10) NOT NULL DEFAULT 'VND',
    source_mode ENUM('REST', 'RABBITMQ') NOT NULL,
    status VARCHAR(30) NOT NULL DEFAULT 'UNPAID',
    created_at VARCHAR(40) NOT NULL,
    received_at VARCHAR(40) NOT NULL,
    processed_at VARCHAR(40) NOT NULL,
    processing_ms DOUBLE NULL,
    CONSTRAINT uq_tuition_bills_event_id UNIQUE (event_id),
    INDEX idx_bills_student_semester (student_id, semester)
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(64) PRIMARY KEY,
    source_mode ENUM('REST', 'RABBITMQ') NOT NULL,
    received_at VARCHAR(40) NOT NULL,
    processed_at VARCHAR(40) NOT NULL,
    result VARCHAR(32) NOT NULL,
    duplicate_hits INT NOT NULL DEFAULT 0,
    details TEXT NULL
) ENGINE=InnoDB;

CREATE TABLE IF NOT EXISTS dead_letter_logs (
    id INT AUTO_INCREMENT PRIMARY KEY,
    event_id VARCHAR(64) NULL,
    raw_payload TEXT NOT NULL,
    reason TEXT NOT NULL,
    received_at VARCHAR(40) NOT NULL,
    routed_to_dlq BOOLEAN NOT NULL DEFAULT TRUE
) ENGINE=InnoDB;

-- ---------------------------------------------------------------------
-- 3. PHÂN QUYỀN TÁCH BIỆT HAI TÀI KHOẢN DATABASE
--    Academic chỉ truy cập được academic_db; Finance chỉ truy cập finance_db
-- ---------------------------------------------------------------------
CREATE USER IF NOT EXISTS 'academic_user'@'%' IDENTIFIED BY 'academic_pass_demo';
GRANT ALL PRIVILEGES ON academic_db.* TO 'academic_user'@'%';

CREATE USER IF NOT EXISTS 'finance_user'@'%' IDENTIFIED BY 'finance_pass_demo';
GRANT ALL PRIVILEGES ON finance_db.* TO 'finance_user'@'%';

FLUSH PRIVILEGES;
