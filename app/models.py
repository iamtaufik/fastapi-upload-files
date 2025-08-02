from sqlalchemy import Column, String, Integer, JSON
from database import Base

class FileMetadata(Base):
    __tablename__ = "file_metadata"

    id = Column(Integer, primary_key=True, index=True)
    file_path = Column(String, nullable=False)
    event_type = Column(String, nullable=False)
    timestamp = Column(String, nullable=False)
    file_size = Column(Integer, nullable=False)
    file_metadata = Column(JSON) 
